# frozen_string_literal: true

require 'temporalio/internal/bridge/api/nexus/nexus'
require 'temporalio/worker'
require 'temporalio/workflow'
require 'test'

class WorkerNexusBridgeTest < Test
  class EchoWorkflow < Temporalio::Workflow::Definition
    def execute(endpoint)
      Temporalio::Workflow.create_nexus_client(endpoint:, service: 'echo').execute_operation(
        'echo', 'ruby bridge echo', schedule_to_close_timeout: 20
      )
    end
  end

  def test_sync_echo_through_ruby_bridge
    bridge = Temporalio::Internal::Bridge::Worker
    task_queue = "nexus-#{SecureRandom.uuid}"
    endpoint = env.server.create_nexus_endpoint(name: task_queue, task_queue:)
    options = bridge::Options.new(
      namespace: env.client.namespace, task_queue:,
      tuner: Temporalio::Worker::Tuner.create_fixed._to_bridge_options,
      max_cached_workflows: 0, nonsticky_to_sticky_poll_ratio: 0.2,
      enable_workflows: false, enable_local_activities: false, enable_remote_activities: false,
      enable_nexus: true, sticky_queue_schedule_to_start_timeout: 10.0,
      max_heartbeat_throttle_interval: 60.0, default_heartbeat_throttle_interval: 30.0,
      max_eager_activity_reservations_per_workflow_task: 0, graceful_shutdown_period: 0.0,
      nondeterminism_as_workflow_fail: false, nondeterminism_as_workflow_fail_for_types: [],
      deployment_options: Temporalio::Worker.default_deployment_options._to_bridge_options,
      plugins: [], disable_payload_error_limit: false
    )
    worker = bridge.new(env.client.connection._core_client, options)
    worker.validate
    queue = Queue.new
    bridge.async_poll_all([worker], queue)
    handler = Thread.new do
      loop do
        index, type, bytes = queue.pop
        break if index.nil?
        raise bytes if bytes.is_a?(Exception)
        next if bytes.nil?
        raise "Unexpected poll type: #{type}" unless type == :nexus

        task = Temporalio::Internal::Bridge::Api::Nexus::NexusTask.decode(bytes).task
        response = Temporalio::Api::Nexus::V1::Response.new(
          start_operation: Temporalio::Api::Nexus::V1::StartOperationResponse.new(
            sync_success: Temporalio::Api::Nexus::V1::StartOperationResponse::Sync.new(
              payload: task.request.start_operation.payload
            )
          )
        )
        completion = Temporalio::Internal::Bridge::Api::Nexus::NexusTaskCompletion.new(
          task_token: task.task_token, completed: response
        )
        completed = Queue.new
        worker.async_complete_nexus_task(completion.to_proto, completed)
        error = completed.pop.first
        raise error if error
      end
    end
    assert_equal 'ruby bridge echo', execute_workflow(EchoWorkflow, task_queue)
  ensure
    worker&.initiate_shutdown
    handler&.value
    bridge.finalize_shutdown_all([worker]) if worker
    env.server.delete_nexus_endpoint(endpoint) if endpoint
  end
end
