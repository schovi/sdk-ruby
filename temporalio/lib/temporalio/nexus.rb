# frozen_string_literal: true

require 'erb'
require 'nexus_rpc'
require 'temporalio/client'
require 'temporalio/internal/nexus/workflow_start_options'
require 'temporalio/internal/nexus/workflow_token'
require 'uri'

module Temporalio
  # Helpers for Temporal-backed Nexus operations.
  module Nexus
    # Temporal facilities for the current Nexus request.
    module Context
      # @return [StartOperationContext, CancelOperationContext] Current handler context.
      def self.current
        Thread.current[:temporalio_nexus_context] || raise('Not in a Nexus handler')
      end

      # @!visibility private
      def self._with_current(context)
        previous = Thread.current[:temporalio_nexus_context]
        Thread.current[:temporalio_nexus_context] = context
        yield
      ensure
        Thread.current[:temporalio_nexus_context] = previous
      end

      # @!visibility private
      def initialize(worker:, endpoint:, **options)
        super(**options)
        @worker = worker
        @endpoint = endpoint
      end

      # @return [String] Target endpoint.
      attr_reader :endpoint

      # @return [Client] Current worker client.
      def client
        @worker.client
      end

      # @return [String] Worker namespace.
      def namespace
        client.namespace
      end

      # @return [String] Worker task queue.
      def task_queue
        @worker.options.task_queue
      end

      # @return [Logger] Worker logger.
      def logger
        @worker.options.logger
      end

      # @return [Metric::Meter] Runtime metric meter.
      def metric_meter
        client.connection.options.runtime.metric_meter
      end
    end

    # Incoming start request with Temporal workflow support.
    class StartOperationContext < NexusRPC::StartOperationContext
      include Context

      # Start a backing workflow with request links and a completion callback.
      # @param workflow [Class<Workflow::Definition>, String, Symbol] Workflow definition or name.
      # @param args [Array<Object>] Workflow arguments.
      # @param id [String] Business workflow ID.
      # @param task_queue [String] Defaults to the handler worker queue.
      # @param options [Hash] Remaining {Client#start_workflow} options.
      # @return [Client::WorkflowHandle] Started workflow.
      def start_workflow(workflow, *args, id:, task_queue: self.task_queue, **options)
        raise NexusRPC::HandlerError.new(:bad_request, 'Missing request ID') if request_id.empty?

        links = inbound_links.filter_map do |link|
          Internal::Nexus::WorkflowToken.link_to_proto(link)
        rescue ArgumentError, URI::InvalidURIError => e
          logger.warn("Ignoring unsupported Nexus workflow link: #{e.message}")
          nil
        end
        token = Internal::Nexus::WorkflowToken.encode(namespace: namespace, workflow_id: id)
        callbacks = []
        if callback_url && !callback_url.empty?
          callbacks << Api::Common::V1::Callback.new(
            nexus: Api::Common::V1::Callback::Nexus.new(
              url: callback_url, header: callback_headers.merge('Nexus-Operation-Token' => token)
            ), links: links
          )
        end
        Internal::Nexus::WorkflowStartOptions.with(
          { request_id: request_id, completion_callbacks: callbacks, links: links }
        ) do
          client.start_workflow(workflow, *args, id: id, task_queue: task_queue, **options)
        end
      end
    end

    # Incoming cancel request with access to the current worker client.
    class CancelOperationContext < NexusRPC::CancelOperationContext
      include Context
    end

    # Starts a workflow whose server callback completes the operation.
    class WorkflowRunOperationHandler < NexusRPC::OperationHandler
      # @yield [context, input] Start a workflow through the context and return its handle.
      # @yieldparam context [StartOperationContext] Incoming request and Temporal facilities.
      # @yieldparam input [Object] Operation input.
      # @yieldreturn [Client::WorkflowHandle] Backing workflow.
      def initialize(&block)
        super()
        raise ArgumentError, 'Expected a workflow start block' unless block

        @block = block
      end

      # @param context [StartOperationContext] Incoming request.
      # @param input [Object] Workflow argument.
      # @return [NexusRPC::StartOperationResultAsync] Accepted operation token.
      def start(context, input)
        raise ArgumentError, 'Expected a Temporal Nexus start context' unless context.is_a?(StartOperationContext)

        handle = @block.call(context, input)
        path = [context.namespace, handle.id, handle.result_run_id].map { |value| ERB::Util.url_encode(value.to_s) }
        context.outbound_links << NexusRPC::Link.new(
          url: "temporal:///namespaces/#{path[0]}/workflows/#{path[1]}/#{path[2]}/history?" \
               'eventID=1&eventType=WorkflowExecutionStarted&referenceType=EventReference',
          type: 'temporal.api.common.v1.Link.WorkflowEvent'
        )
        NexusRPC::StartOperationResultAsync.new(
          Internal::Nexus::WorkflowToken.encode(namespace: context.namespace, workflow_id: handle.id)
        )
      end

      # @param context [CancelOperationContext] Incoming request.
      # @param token [String] Workflow operation token.
      # @return [nil]
      def cancel(context, token)
        raise ArgumentError, 'Expected a Temporal Nexus cancel context' unless context.is_a?(CancelOperationContext)

        begin
          details = Internal::Nexus::WorkflowToken.decode(token)
          raise ArgumentError, 'Namespace mismatch' unless details.fetch('ns') == context.namespace
        rescue ArgumentError
          raise NexusRPC::HandlerError.new(:not_found, 'Invalid workflow operation token')
        end
        context.client.workflow_handle(details.fetch('wid')).cancel
        nil
      rescue Error::RPCError => e
        raise unless e.code == Error::RPCError::Code::NOT_FOUND

        nil
      end
    end
  end
end
