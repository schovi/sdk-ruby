# frozen_string_literal: true

require 'temporalio/internal/bridge/api/nexus/nexus'

module Temporalio
  module Internal
    module Worker
      # Dispatches registered Nexus services.
      class NexusWorker
        def initialize(worker)
          @worker = worker
          @services = worker.options.nexus_services.to_h do |service|
            [service.definition.name, service]
          end
          raise ArgumentError, 'Duplicate Nexus service' if @services.size != worker.options.nexus_services.size
        end

        def handle_task(bytes)
          Temporalio::Worker::ThreadPool.default.execute { execute_task(bytes) }
        end

        def execute_task(bytes)
          task = Bridge::Api::Nexus::NexusTask.decode(bytes)
          return if task.cancel_task

          completion = Bridge::Api::Nexus::NexusTaskCompletion.new(task_token: task.task.task_token)
          begin
            completion.completed = dispatch(task.task.request)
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

        def dispatch(request)
          operation = request.start_operation || request.cancel_operation
          service = @services.fetch(operation.service) do
            raise NexusRPC::HandlerError.new(:not_found, "Unknown service: #{operation.service}")
          end
          handler = service.operation_handler(operation.operation)
          # @type var options: { service: String, operation: String, headers: Hash[String, String] }
          options = { service: operation.service, operation: operation.operation, headers: request.header.to_h }
          if request.cancel_operation
            handler.cancel(NexusRPC::CancelOperationContext.new(**options), operation.operation_token)
            return Api::Nexus::V1::Response.new(cancel_operation: Api::Nexus::V1::CancelOperationResponse.new)
          end
          context = NexusRPC::StartOperationContext.new(
            **options, request_id: operation.request_id, callback_url: operation.callback,
                       callback_headers: operation.callback_header.to_h,
                       inbound_links: operation.links.map { |link| NexusRPC::Link.new(url: link.url, type: link.type) }
          )
          converter = @worker.client.data_converter
          definition = service.definition.operations.fetch(operation.operation)
          input = operation.payload && converter.from_payload(operation.payload, hint: definition.input_type)
          begin
            result = handler.start(context, input)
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
