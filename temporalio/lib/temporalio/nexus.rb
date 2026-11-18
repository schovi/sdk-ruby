# frozen_string_literal: true

require 'nexus_rpc'
require 'temporalio/client'
require 'temporalio/internal/nexus/workflow_token'
require 'uri'

module Temporalio
  # Helpers for Temporal-backed Nexus operations.
  module Nexus
    # Starts a workflow whose server callback completes the operation.
    class WorkflowRunOperationHandler < NexusRPC::OperationHandler
      # @param client [Temporalio::Client] Client for the backing workflow.
      # @param workflow [Class<Temporalio::Workflow::Definition>, String] Workflow to start.
      # @param task_queue [String] Queue for the backing workflow.
      def initialize(client:, workflow:, task_queue:)
        super()
        @client = client
        @workflow = workflow
        @task_queue = task_queue
      end

      # @param context [NexusRPC::StartOperationContext] Incoming request.
      # @param input [Object] Workflow argument.
      # @return [NexusRPC::StartOperationResultAsync] Accepted operation token.
      def start(context, input)
        raise NexusRPC::HandlerError.new(:bad_request, 'Missing request ID') if context.request_id.empty?

        token = Internal::Nexus::WorkflowToken.encode(namespace: @client.namespace, workflow_id: context.request_id)
        callbacks = []
        if context.callback_url && !context.callback_url.empty?
          callbacks << Api::Common::V1::Callback.new(nexus: Api::Common::V1::Callback::Nexus.new(
            url: context.callback_url, header: context.callback_headers.merge('Nexus-Operation-Token' => token)
          ))
        end
        handle = @client.start_workflow(@workflow, input, id: context.request_id, task_queue: @task_queue,
                                                          request_id: context.request_id,
                                                          completion_callbacks: callbacks)
        path = [@client.namespace, handle.id, handle.result_run_id].map { |value| URI.encode_www_form_component(value) }
        context.outbound_links << NexusRPC::Link.new(
          url: "temporal:///namespaces/#{path[0]}/workflows/#{path[1]}/#{path[2]}/history?" \
               'eventID=1&eventType=WorkflowExecutionStarted&referenceType=EventReference',
          type: 'temporal.api.common.v1.Link.WorkflowEvent'
        )
        NexusRPC::StartOperationResultAsync.new(token)
      end

      # @param _context [NexusRPC::CancelOperationContext] Incoming request.
      # @param token [String] Workflow operation token.
      # @return [nil]
      def cancel(_context, token)
        begin
          details = Internal::Nexus::WorkflowToken.decode(token)
          raise ArgumentError, 'Namespace mismatch' unless details.fetch('ns') == @client.namespace
        rescue ArgumentError
          raise NexusRPC::HandlerError.new(:not_found, 'Invalid workflow operation token')
        end
        @client.workflow_handle(details.fetch('wid')).cancel
        nil
      rescue Error::RPCError => e
        raise unless e.code == Error::RPCError::Code::NOT_FOUND

        nil
      end
    end
  end
end
