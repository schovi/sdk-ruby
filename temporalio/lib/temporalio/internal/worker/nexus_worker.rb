# frozen_string_literal: true

require 'temporalio/cancellation'
require 'temporalio/internal/bridge/api/nexus/nexus'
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
          @services = worker.options.nexus_services.to_h do |service|
            [service.definition.name, service]
          end
          raise ArgumentError, 'Duplicate Nexus service' if @services.size != worker.options.nexus_services.size
        end

        class HandlerInbound
          def initialize(handler)
            @handler = handler
          end

          def start_operation(input)
            @handler.start(input.context, input.input)
          end

          def cancel_operation(input)
            @handler.cancel(input.context, input.operation_token)
          end
        end

        def handle_task(bytes)
          task = Bridge::Api::Nexus::NexusTask.decode(bytes)
          if task.cancel_task
            cancel = @tasks_mutex.synchronize { @tasks[task.cancel_task.task_token] }
            cancel&.call(reason: task.cancel_task.reason.to_s)
            return
          end

          cancellation, cancel = Cancellation.new
          token = task.task.task_token
          @tasks_mutex.synchronize { @tasks[token] = cancel }
          begin
            Temporalio::Worker::ThreadPool.default.execute do
              execute_task(bytes, cancellation)
            ensure
              finish_task(token)
            end
          rescue Exception # rubocop:disable Lint/RescueException -- Scheduling failure must release the task.
            finish_task(token)
            raise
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

        def execute_task(bytes, cancellation = Cancellation.new)
          task = Bridge::Api::Nexus::NexusTask.decode(bytes)
          completion = Bridge::Api::Nexus::NexusTaskCompletion.new(task_token: task.task.task_token)
          begin
            completion.completed = dispatch(task.task.request, cancellation)
          rescue NexusRPC::HandlerError => e
            completion.error = Api::Nexus::V1::HandlerError.new(
              error_type: e.type.to_s, failure: Api::Nexus::V1::Failure.new(message: e.message),
              retry_behavior: :"NEXUS_HANDLER_ERROR_RETRY_BEHAVIOR_#{e.retry_behavior.to_s.upcase}"
            )
          rescue StandardError => e
            @worker.options.logger.error(e)
            completion.error = Api::Nexus::V1::HandlerError.new(
              error_type: 'internal', failure: Api::Nexus::V1::Failure.new(message: 'Internal handler error')
            )
          end
          queue = Queue.new
          @worker._bridge_worker.async_complete_nexus_task(completion.to_proto, queue)
          error = queue.pop.first
          raise error if error
        end

        def dispatch(request, cancellation = Cancellation.new)
          operation = request.start_operation || request.cancel_operation
          service = @services.fetch(operation.service) do
            raise NexusRPC::HandlerError.new(:not_found, "Unknown service: #{operation.service}")
          end
          handler = service.operation_handler(operation.operation)
          inbound = HandlerInbound.new(handler)
          @worker.options.interceptors.reverse_each do |interceptor|
            inbound = interceptor.intercept_nexus(inbound) if interceptor.is_a?(Temporalio::Worker::Interceptor::Nexus)
          end
          # @type var options: { service: String, operation: String, headers: Hash[String, String] }
          options = { service: operation.service, operation: operation.operation, headers: request.header.to_h }
          if request.cancel_operation
            context = NexusRPC::CancelOperationContext.new(**options, task_cancellation: cancellation)
            inbound.cancel_operation(Temporalio::Worker::Interceptor::Nexus::CancelOperationInput.new(
                                       context: context, operation_token: operation.operation_token
                                     ))
            return Api::Nexus::V1::Response.new(cancel_operation: Api::Nexus::V1::CancelOperationResponse.new)
          end
          context = NexusRPC::StartOperationContext.new(
            **options, task_cancellation: cancellation, request_id: operation.request_id,
                       callback_url: operation.callback,
                       callback_headers: operation.callback_header.to_h,
                       inbound_links: operation.links.map { |link| NexusRPC::Link.new(url: link.url, type: link.type) }
          )
          converter = @worker.client.data_converter
          definition = service.definition.operations.fetch(operation.operation)
          input = operation.payload && converter.from_payload(operation.payload, hint: definition.input_type)
          begin
            result = inbound.start_operation(
              Temporalio::Worker::Interceptor::Nexus::StartOperationInput.new(context: context, input: input)
            )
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
            response = Api::Nexus::V1::StartOperationResponse.new(
              operation_error: Api::Nexus::V1::UnsuccessfulOperationError.new(
                operation_state: e.state.to_s, failure: Api::Nexus::V1::Failure.new(message: e.message)
              )
            )
          end
          Api::Nexus::V1::Response.new(start_operation: response)
        end
      end
    end
  end
end
