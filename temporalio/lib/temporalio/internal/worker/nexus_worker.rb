# frozen_string_literal: true

require 'temporalio/cancellation'
require 'temporalio/internal/bridge/api/nexus/nexus'
require 'temporalio/nexus'
require 'temporalio/worker/interceptor'

module Temporalio
  module Internal
    module Worker
      # Dispatches registered Nexus services.
      class NexusWorker
        def initialize(worker)
          @worker = worker
          @tasks_mutex = Mutex.new
          @tasks_complete = ConditionVariable.new
          @tasks = {}
          @services = worker.options.nexus_services.to_h { |service| [service.definition.name, service] }
          raise ArgumentError, 'Duplicate Nexus service' if @services.size != worker.options.nexus_services.size
        end

        class HandlerInbound < Temporalio::Worker::Interceptor::Nexus::Inbound
          def initialize(handler) # rubocop:disable Lint/MissingSuper -- Terminal handlers never forward to another interceptor.
            @handler = handler
          end

          def start_operation(input)
            @handler.start(input.context, input.input)
          end

          def cancel_operation(input)
            @handler.cancel(input.context, input.operation_token)
          end
        end

        class TaskCancellation < Cancellation
          def initialize(logger)
            super()
            @logger = logger
          end

          def add_cancel_callback(&block)
            super do
              block.call
            rescue StandardError => e
              @logger.error('Nexus cancellation callback failed')
              @logger.error(e)
            end
          end
        end

        def handle_task(bytes)
          task = Bridge::Api::Nexus::NexusTask.decode(bytes)
          if task.cancel_task
            cancel = @tasks_mutex.synchronize { @tasks[task.cancel_task.task_token] }
            begin
              cancel&.call(reason: task.cancel_task.reason.to_s)
            rescue StandardError => e
              @worker.options.logger.error('Nexus cancellation callback failed')
              @worker.options.logger.error(e)
            end
            return
          end

          cancellation, cancel = TaskCancellation.new(@worker.options.logger)
          token = task.task.task_token
          @tasks_mutex.synchronize { @tasks[token] = cancel }
          begin
            Temporalio::Worker::ThreadPool.default.execute do
              execute_task(task, cancellation)
            ensure
              finish_task(token)
            end
          rescue Exception => e # rubocop:disable Lint/RescueException -- Core requires a completion even if scheduling fails.
            complete_task(task, cancellation, error: e)
            finish_task(token)
          end
        end

        def finish_task(token)
          @tasks_mutex.synchronize do
            @tasks.delete(token)
            @tasks_complete.broadcast if @tasks.empty?
          end
        end

        def wait_all_complete
          @tasks_mutex.synchronize { @tasks_complete.wait(@tasks_mutex) until @tasks.empty? }
        end

        def execute_task(task, cancellation)
          response = dispatch(task.task.request, cancellation,
                              request_deadline: task.request_deadline&.to_time, endpoint: task.endpoint)
          complete_task(task, cancellation, response: response)
        rescue Exception => e # rubocop:disable Lint/RescueException -- User code must not strand Core tasks.
          complete_task(task, cancellation, error: e)
        end

        def complete_task(task, cancellation, response: nil, error: nil)
          completion = Bridge::Api::Nexus::NexusTaskCompletion.new(task_token: task.task.task_token)
          if cancellation.canceled?
            completion.ack_cancel = true
          elsif error
            @worker.options.logger.warn(error) unless error.is_a?(NexusRPC::HandlerError)
            begin
              completion.failure = @worker.client.data_converter.to_failure(handler_error(error))
            rescue Exception => e # rubocop:disable Lint/RescueException -- A broken converter cannot strand Core.
              @worker.options.logger.error(e)
              completion.failure = Api::Failure::V1::Failure.new(
                message: 'Failed to convert Nexus handler error',
                nexus_handler_failure_info: Api::Failure::V1::NexusHandlerFailureInfo.new(type: 'INTERNAL')
              )
            end
          else
            completion.completed = response
          end
          queue = Queue.new
          @worker._bridge_worker.async_complete_nexus_task(completion.to_proto, queue)
          error = queue.pop.first
          raise error if error
        rescue Exception => e # rubocop:disable Lint/RescueException -- Completion errors must not kill pool threads.
          @worker.options.logger.error('Failed to send Nexus task completion')
          @worker.options.logger.error(e)
          nil
        end

        def handler_error(error)
          type = :internal
          retry_behavior = :unspecified
          message = 'Internal handler error'
          case error
          when NexusRPC::HandlerError
            type = error.type
            retry_behavior = error.retry_behavior
            message = error.message
          when Error::ApplicationError
            retry_behavior = error.non_retryable ? :non_retryable : :retryable
            message = 'Handler application error'
          when Error::WorkflowAlreadyStartedError
            retry_behavior = :non_retryable
            message = error.message
          when Error::RPCError
            message = error.message
            case error.code
            when Error::RPCError::Code::INVALID_ARGUMENT then type = :bad_request
            when Error::RPCError::Code::NOT_FOUND then type = :not_found
            when Error::RPCError::Code::RESOURCE_EXHAUSTED then type = :resource_exhausted
            when Error::RPCError::Code::UNIMPLEMENTED then type = :not_implemented
            when Error::RPCError::Code::DEADLINE_EXCEEDED then type = :upstream_timeout
            when Error::RPCError::Code::ABORTED, Error::RPCError::Code::UNAVAILABLE then type = :unavailable
            when Error::RPCError::Code::ALREADY_EXISTS, Error::RPCError::Code::FAILED_PRECONDITION,
                 Error::RPCError::Code::OUT_OF_RANGE
              retry_behavior = :non_retryable
            end
          end
          converted = Error::NexusHandlerError.new(
            message, error_type: type.to_s.upcase,
                     retry_behavior: Api::Enums::V1::NexusHandlerErrorRetryBehavior.const_get(
                       "NEXUS_HANDLER_ERROR_RETRY_BEHAVIOR_#{retry_behavior.to_s.upcase}"
                     )
          )
          Error._with_backtrace_and_cause(converted, backtrace: error.backtrace, cause: error)
        end

        def dispatch(request, cancellation = Cancellation.new, request_deadline: nil, endpoint: '')
          operation = request.start_operation || request.cancel_operation
          raise NexusRPC::HandlerError.new(:not_implemented, 'Unknown Nexus request') unless operation

          service = @services.fetch(operation.service) do
            raise NexusRPC::HandlerError.new(:not_found, "Unknown service: #{operation.service}")
          end
          handler = service.operation_handler(operation.operation)
          inbound = HandlerInbound.new(handler)
          (@worker.client.options.interceptors + @worker.options.interceptors).reverse_each do |interceptor|
            inbound = interceptor.intercept_nexus(inbound) if interceptor.is_a?(Temporalio::Worker::Interceptor::Nexus)
          end
          options = { service: operation.service, operation: operation.operation, headers: request.header.to_h,
                      task_cancellation: cancellation, request_deadline: request_deadline }
          if request.cancel_operation
            context = Temporalio::Nexus::CancelOperationContext.new(worker: @worker, endpoint: endpoint, **options)
            Temporalio::Nexus::Context._with_current(context) do
              inbound.cancel_operation(Temporalio::Worker::Interceptor::Nexus::CancelOperationInput.new(
                                         context: context, operation_token: operation.operation_token
                                       ))
            end
            return Api::Nexus::V1::Response.new(cancel_operation: Api::Nexus::V1::CancelOperationResponse.new)
          end
          context = Temporalio::Nexus::StartOperationContext.new(
            worker: @worker, endpoint: endpoint, **options, request_id: operation.request_id,
            callback_url: operation.callback,
            callback_headers: operation.callback_header.to_h, inbound_links: inbound_links(operation.links)
          )
          converter = @worker.client.data_converter
          definition = service.definition.operations.fetch(operation.operation)
          begin
            input = operation.payload && converter.from_payload(operation.payload, hint: definition.input_type)
          rescue StandardError
            raise NexusRPC::HandlerError.new(:bad_request, 'Invalid Nexus input payload',
                                             retry_behavior: :non_retryable)
          end
          begin
            result = Temporalio::Nexus::Context._with_current(context) do
              inbound.start_operation(
                Temporalio::Worker::Interceptor::Nexus::StartOperationInput.new(context: context, input: input)
              )
            end
            links = context.outbound_links.map { |link| Api::Nexus::V1::Link.new(url: link.url, type: link.type) }
            response = if result.is_a?(NexusRPC::StartOperationResultAsync)
                         Api::Nexus::V1::StartOperationResponse.new(
                           async_success: Api::Nexus::V1::StartOperationResponse::Async.new(
                             operation_token: result.token, links:
                           )
                         )
                       else
                         value = result.is_a?(NexusRPC::StartOperationResultSync) ? result.value : result
                         Api::Nexus::V1::StartOperationResponse.new(
                           sync_success: Api::Nexus::V1::StartOperationResponse::Sync.new(
                             payload: converter.to_payload(value, hint: definition.output_type), links:
                           )
                         )
                       end
          rescue NexusRPC::OperationError => e
            failure = if e.state == :canceled
                        Error::CanceledError.new(e.message)
                      else
                        Error::ApplicationError.new(e.message, type: 'OperationError', non_retryable: true)
                      end
            failure = Error._with_backtrace_and_cause(failure, backtrace: e.backtrace, cause: e.cause)
            response = Api::Nexus::V1::StartOperationResponse.new(failure: converter.to_failure(failure))
          end
          Api::Nexus::V1::Response.new(start_operation: response)
        end

        def inbound_links(links)
          links.filter_map do |link|
            NexusRPC::Link.new(url: link.url, type: link.type)
          rescue ArgumentError, URI::InvalidURIError => e
            @worker.options.logger.warn("Ignoring invalid Nexus link: #{e.message}")
            nil
          end
        end
      end
    end
  end
end
