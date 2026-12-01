# frozen_string_literal: true

require 'temporalio/internal/bridge/api/nexus/nexus'
require 'temporalio/nexus'
require 'temporalio/worker'
require 'temporalio/workflow'
require 'test'

class WorkerNexusBridgeTest < Test
  class EchoWorkflow < Temporalio::Workflow::Definition
    def execute(endpoint, input = 'ruby bridge echo')
      Temporalio::Workflow.create_nexus_client(endpoint:, service: 'echo').execute_operation(
        'echo', input, schedule_to_close_timeout: 20
      )
    end
  end

  class BackingWorkflow < Temporalio::Workflow::Definition
    def execute(input)
      input
    end
  end

  def test_workflow_handler_callback
    task_queue = "nexus-#{SecureRandom.uuid}"
    endpoint = env.server.create_nexus_endpoint(name: task_queue, task_queue:)
    business_id = "business id/日本語/#{SecureRandom.uuid}"
    caller_id = "nexus-caller-#{SecureRandom.uuid}"
    handles = Queue.new
    request_links = Queue.new
    start_requests = Queue.new
    workflow_service = env.client.workflow_service
    original_start = workflow_service.method(:start_workflow_execution)
    workflow_service.define_singleton_method(:start_workflow_execution) do |request, **options|
      start_requests << request if request.workflow_id == business_id
      original_start.call(request, **options)
    end
    service = NexusRPC::ServiceHandler.new(
      definition: NexusRPC::ServiceDefinition.new(
        name: 'echo', operations: [NexusRPC::OperationDefinition.new(name: 'echo')]
      ), handlers: { 'echo' => Temporalio::Nexus::WorkflowRunOperationHandler.new do |context, input|
        request_links << context.inbound_links
        handle = context.start_workflow(BackingWorkflow, input, id: business_id,
                                                                execution_timeout: 60, memo: { 'source' => 'nexus' })
        handles << handle
        handle
      end }
    )
    worker = Temporalio::Worker.new(client: env.client, task_queue:, workflows: [BackingWorkflow],
                                    nexus_services: [service])
    worker.run do
      assert_equal 'callback result', execute_workflow(EchoWorkflow, task_queue, 'callback result', id: caller_id)
      handle = handles.pop
      assert_equal business_id, handle.id
      event = handle.fetch_history_events.first
      attributes = event.workflow_execution_started_event_attributes
      assert_equal task_queue, attributes.task_queue.name
      assert_equal 60, attributes.workflow_execution_timeout.seconds
      inbound_links = request_links.pop
      assert_equal 1, inbound_links.size, 'Expected one inbound caller link'
      expected_links = inbound_links.map { |link| Temporalio::Internal::Nexus::WorkflowToken.link_to_proto(link) }
      caller_link = expected_links.first.workflow_event
      assert_equal caller_id, caller_link.workflow_id
      assert_equal env.client.namespace, caller_link.namespace
      assert_equal :EVENT_TYPE_NEXUS_OPERATION_SCHEDULED, caller_link.event_ref.event_type
      start_request = start_requests.pop
      assert_equal expected_links, start_request.links.to_a
      assert_equal expected_links, start_request.completion_callbacks.first.links.to_a
      assert_equal expected_links, attributes.completion_callbacks.first.links.to_a
      # The server removes request links that also appear in Nexus callback links.
      assert_empty event.links
      assert_equal 'nexus', env.client.data_converter.from_payload(attributes.memo.fields['source'])
      token = attributes.completion_callbacks.first.nexus.header['nexus-operation-token']
      assert_equal business_id, Temporalio::Internal::Nexus::WorkflowToken.decode(token).fetch('wid')
    end
  ensure
    workflow_service.define_singleton_method(:start_workflow_execution, original_start) if original_start
    env.server.delete_nexus_endpoint(endpoint) if endpoint
  end

  class CancelBackingWorkflow < Temporalio::Workflow::Definition
    def execute(_input)
      Temporalio::Workflow.wait_condition { false }
    end
  end

  class CancelOperationWorkflow < Temporalio::Workflow::Definition
    def execute(endpoint)
      cancellation, cancel = Temporalio::Cancellation.new
      handle = Temporalio::Workflow.create_nexus_client(endpoint:, service: 'echo').start_operation(
        'echo', 'cancel', schedule_to_close_timeout: 20, cancellation:
      )
      cancel.call
      handle.result
    end
  end

  def test_workflow_handler_cancellation
    task_queue = "nexus-#{SecureRandom.uuid}"
    endpoint = env.server.create_nexus_endpoint(name: task_queue, task_queue:)
    handler = Temporalio::Nexus::WorkflowRunOperationHandler.new do |context, input|
      context.start_workflow(CancelBackingWorkflow, input, id: context.request_id)
    end
    service = NexusRPC::ServiceHandler.new(
      definition: NexusRPC::ServiceDefinition.new(
        name: 'echo', operations: [NexusRPC::OperationDefinition.new(name: 'echo')]
      ), handlers: { 'echo' => handler }
    )
    worker = Temporalio::Worker.new(client: env.client, task_queue:, workflows: [CancelBackingWorkflow],
                                    nexus_services: [service])
    worker.run do
      error = assert_raises(Temporalio::Error::WorkflowFailedError) do
        execute_workflow(CancelOperationWorkflow, task_queue)
      end
      assert_instance_of Temporalio::Error::NexusOperationError, error.cause
      assert_instance_of Temporalio::Error::CanceledError, error.cause.cause
      token = Temporalio::Internal::Nexus::WorkflowToken.encode(namespace: env.client.namespace,
                                                                workflow_id: SecureRandom.uuid)
      cancel_context = Temporalio::Nexus::CancelOperationContext.new(
        worker: worker, endpoint: task_queue, service: 'echo', operation: 'echo'
      )
      assert_nil handler.cancel(cancel_context, token)
      assert_nil handler.cancel(cancel_context, token)
    end
  ensure
    env.server.delete_nexus_endpoint(endpoint) if endpoint
  end

  class AsyncHandler < NexusRPC::OperationHandler
    attr_reader :canceled_token

    def start(_context, _input)
      NexusRPC::StartOperationResultAsync.new('token')
    end

    def cancel(_context, token)
      @canceled_token = token
    end
  end

  def test_dispatch_async_cancel_missing_service_and_duplicate_registration
    handler = AsyncHandler.new
    service = NexusRPC::ServiceHandler.new(
      definition: NexusRPC::ServiceDefinition.new(
        name: 'echo', operations: [NexusRPC::OperationDefinition.new(name: 'echo')]
      ), handlers: { 'echo' => handler }
    )
    worker = Temporalio::Worker.new(client: env.client, task_queue: SecureRandom.uuid, nexus_services: [service])
    dispatcher = Temporalio::Internal::Worker::NexusWorker.new(worker)
    request = Temporalio::Api::Nexus::V1::Request.new(
      start_operation: Temporalio::Api::Nexus::V1::StartOperationRequest.new(
        service: 'echo', operation: 'echo', request_id: 'request'
      )
    )
    assert_equal 'token', dispatcher.dispatch(request).start_operation.async_success.operation_token
    request = Temporalio::Api::Nexus::V1::Request.new(
      cancel_operation: Temporalio::Api::Nexus::V1::CancelOperationRequest.new(
        service: 'echo', operation: 'echo', operation_token: 'token'
      )
    )
    assert dispatcher.dispatch(request).cancel_operation
    assert_equal 'token', handler.canceled_token
    request.cancel_operation.service = 'missing'
    assert_equal :not_found, assert_raises(NexusRPC::HandlerError) { dispatcher.dispatch(request) }.type
    assert_raises(ArgumentError) do
      Temporalio::Worker.new(client: env.client, task_queue: SecureRandom.uuid, nexus_services: [service, service])
    end
  end

  def test_sync_echo_through_ruby_bridge
    task_queue = "nexus-#{SecureRandom.uuid}"
    endpoint = env.server.create_nexus_endpoint(name: task_queue, task_queue:)
    definition = NexusRPC::ServiceDefinition.new(
      name: 'echo', operations: [NexusRPC::OperationDefinition.new(name: 'echo')]
    )
    service = NexusRPC::ServiceHandler.new(
      definition:, handlers: { 'echo' => NexusRPC::SyncOperationHandler.new do |_context, input|
        raise NexusRPC::OperationError, 'Rejected input' if input == 'fail'

        input
      end }
    )
    worker = Temporalio::Worker.new(client: env.client, task_queue:, nexus_services: [service])
    worker.run do
      assert_equal 'ruby bridge echo', execute_workflow(EchoWorkflow, task_queue)
      assert_raises(Temporalio::Error::WorkflowFailedError) do
        execute_workflow(EchoWorkflow, task_queue, 'fail')
      end
    end
  ensure
    env.server.delete_nexus_endpoint(endpoint) if endpoint
  end
end
