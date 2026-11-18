# frozen_string_literal: true

require 'test'
require 'temporalio/worker'
require 'temporalio/internal/bridge/api/nexus/nexus'

class Phase1NexusTest < Test
  class Caller < Temporalio::Workflow::Definition
    def execute(endpoint)
      Temporalio::Workflow.create_nexus_client(endpoint: endpoint, service: 'echo').execute_operation(
        'echo', 'ruby-handler', schedule_to_close_timeout: 15
      )
    end
  end

  def test_ruby_handler_echo
    queue_name = "ruby-nexus-#{SecureRandom.uuid}"
    endpoint = env.server.create_nexus_endpoint(name: queue_name, task_queue: queue_name)
    bridge = Temporalio::Internal::Bridge::Worker
    original_new = bridge.method(:new)
    handler = nil
    bridge.define_singleton_method(:new) do |client, options|
      options.enable_nexus = true
      options.enable_workflows = false
      options.max_cached_workflows = 0
      original_new.call(client, options)
    end
    begin
      handler = Temporalio::Worker.new(client: env.client, task_queue: queue_name, workflows: [Caller])._bridge_worker
    ensure
      bridge.define_singleton_method(:new, original_new)
    end
    handler.validate
    events = Queue.new
    bridge.async_poll_all([handler], events)
    handled = Queue.new
    poller = Thread.new do
      loop do
        index, type, bytes = events.pop
        break if index.nil?
        raise bytes if bytes.is_a?(Exception)
        next if bytes.nil?
        raise "Unexpected poll type #{type}" unless type == :nexus

        task = Temporalio::Internal::Bridge::Api::Nexus::NexusTask.decode(bytes).task
        request = task.request.start_operation
        raise 'Unexpected operation' unless request.service == 'echo' && request.operation == 'echo'

        handler.complete_nexus_task(Temporalio::Internal::Bridge::Api::Nexus::NexusTaskCompletion.new(
          task_token: task.task_token,
          completed: Temporalio::Api::Nexus::V1::Response.new(
            start_operation: Temporalio::Api::Nexus::V1::StartOperationResponse.new(
              sync_success: Temporalio::Api::Nexus::V1::StartOperationResponse::Sync.new(payload: request.payload)
            )
          )
        ))
        handled << true
      end
    end
    assert_equal 'ruby-handler', execute_workflow(Caller, queue_name)
    assert handled.pop
  ensure
    handler&.initiate_shutdown
    poller&.value
    bridge.finalize_shutdown_all([handler]) if handler
    env.server.delete_nexus_endpoint(endpoint) if endpoint
  end
end
