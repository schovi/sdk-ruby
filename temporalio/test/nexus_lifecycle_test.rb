# frozen_string_literal: true

require 'temporalio/worker'
require 'test'

class NexusLifecycleTest < Test
  def test_cancellation_and_shutdown
    host = Temporalio::Worker.allocate
    host.define_singleton_method(:options) { Struct.new(:nexus_services).new([]) }
    worker = Temporalio::Internal::Worker::NexusWorker.new(host)
    started = Queue.new
    release = Queue.new
    worker.define_singleton_method(:execute_task) do |_bytes, cancellation|
      started << cancellation
      release.pop
    end
    api = Temporalio::Internal::Bridge::Api::Nexus
    response = Temporalio::Api::WorkflowService::V1::PollNexusTaskQueueResponse.new(task_token: 'a')
    task = api::NexusTask.new(task: response)
    worker.handle_task(task.to_proto)
    cancellation = started.pop
    waiter = Thread.new { worker.wait_all_complete }
    worker.handle_task(api::NexusTask.new(cancel_task: api::CancelNexusTask.new(task_token: 'a')).to_proto)
    assert cancellation.canceled?
    assert waiter.alive?
    release << true
    assert waiter.join(5)
    assert_empty worker.instance_variable_get(:@tasks)
  ensure
    release << true if release
    waiter&.join(5)
  end

  def test_completion_failure_releases_task
    host = Temporalio::Worker.allocate
    host.define_singleton_method(:options) { Struct.new(:nexus_services).new([]) }
    bridge = Object.new
    bridge.define_singleton_method(:async_complete_nexus_task) do |_bytes, queue|
      queue << [RuntimeError.new('completion failed')]
    end
    host.define_singleton_method(:_bridge_worker) { bridge }
    worker = Temporalio::Internal::Worker::NexusWorker.new(host)
    worker.define_singleton_method(:dispatch) do |_request, _cancellation|
      Temporalio::Api::Nexus::V1::Response.new
    end
    failures = Queue.new
    worker.define_singleton_method(:execute_task) do |bytes, cancellation|
      super(bytes, cancellation)
    rescue RuntimeError => e
      failures << e
    end
    api = Temporalio::Internal::Bridge::Api::Nexus
    response = Temporalio::Api::WorkflowService::V1::PollNexusTaskQueueResponse.new(task_token: 'failure')
    worker.handle_task(api::NexusTask.new(task: response).to_proto)
    assert_equal 'completion failed', failures.pop.message
    waiter = Thread.new { worker.wait_all_complete }
    assert waiter.join(5)
    assert_empty worker.instance_variable_get(:@tasks)
  ensure
    waiter&.join(5)
  end
end
