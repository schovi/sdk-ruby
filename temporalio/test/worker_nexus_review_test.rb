# frozen_string_literal: true

require 'stringio'
require 'temporalio/nexus'
require 'temporalio/worker'
require 'temporalio/workflow'
require 'test'

class WorkerNexusReviewTest < Test
  class CallOperationWorkflow < Temporalio::Workflow::Definition
    def execute(endpoint, operation = 'run', input = 'value', options = {})
      service = options.fetch('service', 'review')
      Temporalio::Workflow.create_nexus_client(endpoint:, service:).execute_operation(
        operation, input, schedule_to_close_timeout: options.fetch('timeout', 20)
      )
    end
  end

  class ParallelOperationsWorkflow < Temporalio::Workflow::Definition
    def execute(endpoint, count)
      client = Temporalio::Workflow.create_nexus_client(endpoint:, service: 'review')
      futures = count.times.map do |index|
        Temporalio::Workflow::Future.new do
          client.execute_operation('run', index, schedule_to_close_timeout: 20)
        end
      end
      futures.map(&:wait)
    end
  end

  class RecordingInterceptor
    include Temporalio::Client::Interceptor
    include Temporalio::Worker::Interceptor::Nexus

    def initialize(events)
      @events = events
    end

    def intercept_nexus(next_interceptor)
      Inbound.new(next_interceptor, @events)
    end

    class Inbound < Temporalio::Worker::Interceptor::Nexus::Inbound
      def initialize(next_interceptor, events)
        super(next_interceptor)
        @events = events
      end

      def start_operation(input)
        @events << [input.context.service, input.context.operation]
        super
      end
    end
  end

  class TrackingSlotSupplier < Temporalio::Worker::Tuner::SlotSupplier::Custom
    attr_reader :events

    def initialize
      super
      @events = Queue.new
    end

    def reserve_slot(context, _cancellation)
      @events << context
      yield Object.new
    end

    def try_reserve_slot(_context)
      Object.new
    end

    def mark_slot_used(context)
      @events << context.slot_info
    end

    def release_slot(context)
      @events << context.slot_info if context.slot_info
    end
  end

  NexusRPC::HandlerError::TYPES.each do |type|
    define_method("test_handler_error_#{type}") do
      # @type self: WorkerNexusReviewTest
      attempts = Queue.new
      with_nexus_worker(NexusRPC::SyncOperationHandler.new do
        attempts << true
        raise NexusRPC::HandlerError.new(type, "rejected #{type}", retry_behavior: :non_retryable)
      end) do |endpoint, _worker|
        error = operation_failure(endpoint)
        assert_instance_of Temporalio::Error::NexusHandlerError, error
        assert_equal type.to_s.upcase.to_sym, error.error_type
        assert_equal Temporalio::Error::NexusHandlerError::RetryBehavior::NON_RETRYABLE, error.retry_behavior
        assert_equal 1, attempts.size
      end
    end
  end

  def test_missing_service_and_operation_fail_without_retry
    with_nexus_worker(NexusRPC::SyncOperationHandler.new { |_context, input| input }) do |endpoint, _worker|
      { 'missing' => 'run', 'review' => 'missing' }.each do |service, operation|
        error = operation_failure(endpoint, operation:, service:)
        assert_instance_of Temporalio::Error::NexusHandlerError, error
        assert_equal :NOT_FOUND, error.error_type
      end
    end
  end

  def test_application_error_preserves_type_details_and_cause
    with_nexus_worker(NexusRPC::SyncOperationHandler.new do
      raise ArgumentError, 'root cause'
    rescue ArgumentError
      raise Temporalio::Error::ApplicationError.new('invalid input', { 'field' => 'name' },
                                                    type: 'RejectedInput', non_retryable: true)
    end) do |endpoint, _worker|
      error = operation_failure(endpoint)
      assert_instance_of Temporalio::Error::NexusHandlerError, error
      assert_equal :INTERNAL, error.error_type
      assert_equal Temporalio::Error::NexusHandlerError::RetryBehavior::NON_RETRYABLE, error.retry_behavior
      assert_instance_of Temporalio::Error::ApplicationError, error.cause
      assert_equal 'RejectedInput', error.cause.type
      assert_equal [{ 'field' => 'name' }], error.cause.details
      assert_equal 'root cause', error.cause.cause.message
      refute_empty error.cause.backtrace
    end
  end

  def test_operation_error_preserves_application_failure
    with_nexus_worker(NexusRPC::SyncOperationHandler.new do
      raise Temporalio::Error::ApplicationError.new('denied', 42, type: 'BusinessRule', non_retryable: true)
    rescue Temporalio::Error::ApplicationError
      raise NexusRPC::OperationError, 'operation failed'
    end) do |endpoint, _worker|
      error = operation_failure(endpoint)
      assert_instance_of Temporalio::Error::ApplicationError, error
      assert_equal 'operation failed', error.message
      assert_instance_of Temporalio::Error::ApplicationError, error.cause
      assert_equal 'BusinessRule', error.cause.type
      assert_equal [42], error.cause.details
    end
  end

  def test_non_standard_error_completes_task_and_allows_shutdown
    attempts = 0
    with_nexus_worker(NexusRPC::SyncOperationHandler.new do |_context, input|
      attempts += 1
      raise NotImplementedError, 'first attempt' if attempts == 1

      input
    end) do |endpoint, _worker|
      assert_equal 'value', execute_workflow(CallOperationWorkflow, endpoint)
      assert_equal 2, attempts
    end
  end

  def test_client_level_interceptor_wraps_real_worker
    events = Queue.new
    client = env.reconnect_client(interceptors: [RecordingInterceptor.new(events)])
    with_nexus_worker(NexusRPC::SyncOperationHandler.new { |_context, input| input }, client:) do |endpoint, _worker|
      assert_equal 'value', execute_workflow(CallOperationWorkflow, endpoint)
      assert_equal %w[review run], events.pop
      assert_empty events
    end
  end

  def test_context_and_replaced_client
    contexts = Queue.new
    with_nexus_worker(NexusRPC::SyncOperationHandler.new do |context, input|
      current = Temporalio::Nexus::Context.current
      contexts << [context, current, current.client, Thread.current]
      input
    end) do |endpoint, worker|
      [env.client, env.reconnect_client].each do |client|
        worker.client = client
        assert_equal 'value', execute_workflow(CallOperationWorkflow, endpoint)
        context, current, actual_client, thread = contexts.pop
        assert_same context, current
        assert_same client, actual_client
        assert_equal client.namespace, context.namespace
        assert_equal worker.task_queue, context.task_queue
        refute_empty context.endpoint
        assert_kind_of Time, context.request_deadline
        assert_same worker.options.logger, context.logger
        assert_same client.connection.options.runtime.metric_meter, context.metric_meter
        assert_nil thread[:temporalio_nexus_context]
      end
      assert_raises(RuntimeError) { Temporalio::Nexus::Context.current }
    end
  end

  def test_request_timeout_cancels_handler_and_worker_keeps_polling
    cancellations = Queue.new
    attempts = 0
    with_nexus_worker(NexusRPC::SyncOperationHandler.new do |context, input|
      attempts += 1
      if input == 'wait' && attempts == 1
        cancellation = context.task_cancellation or raise 'Missing task cancellation'
        cancellation.wait
        cancellations << cancellation.canceled_reason
      end
      input
    end) do |endpoint, _worker|
      assert_equal 'wait', execute_workflow(CallOperationWorkflow, endpoint, 'run', 'wait')
      assert_equal 'TIMED_OUT', Timeout.timeout(5) { cancellations.pop }
      assert_equal 2, attempts
      assert_equal 'value', execute_workflow(CallOperationWorkflow, endpoint)
    end
  end

  def test_raising_cancel_callback_keeps_worker_running
    cancellations = Queue.new
    attempts = 0
    with_nexus_worker(NexusRPC::SyncOperationHandler.new do |context, input|
      attempts += 1
      if input == 'wait' && attempts == 1
        cancellation = context.task_cancellation or raise 'Missing task cancellation'
        cancellation.add_cancel_callback { raise 'cancel callback failed' }
        cancellation.wait
        cancellations << cancellation.canceled_reason
      end
      input
    end) do |endpoint, _worker|
      assert_equal 'wait', execute_workflow(CallOperationWorkflow, endpoint, 'run', 'wait')
      assert_equal 'TIMED_OUT', Timeout.timeout(5) { cancellations.pop }
      assert_equal 2, attempts
      assert_equal 'value', execute_workflow(CallOperationWorkflow, endpoint)
    end
  end

  def test_shutdown_cancels_in_flight_handler
    task_queue = "nexus-review-#{SecureRandom.uuid}"
    endpoint = env.server.create_nexus_endpoint(name: task_queue, task_queue:)
    started = Queue.new
    canceled = Queue.new
    service = service_for(NexusRPC::SyncOperationHandler.new do |context, _input|
      started << true
      task_cancellation = context.task_cancellation or raise 'Missing task cancellation'
      task_cancellation.wait
      canceled << task_cancellation.canceled_reason
      nil
    end)
    cancellation, cancel = Temporalio::Cancellation.new
    worker = Temporalio::Worker.new(client: env.client, task_queue:, nexus_services: [service])
    runner = Thread.new { worker.run(cancellation:) }
    execute_workflow(CallOperationWorkflow, task_queue) do |handle|
      Timeout.timeout(10) { started.pop }
      cancel.call
      assert runner.join(5), 'Nexus shutdown waits after handler cancellation'
      runner.value
      assert_equal 'WORKER_SHUTDOWN', canceled.pop
      handle.terminate
    end
  ensure
    cancel&.call
    runner&.join(5)
    env.server.delete_nexus_endpoint(endpoint) if endpoint
  end

  def test_twenty_four_parallel_operations_with_configured_slots
    count = 24
    slots = 4
    started = Queue.new
    release = Queue.new
    active = 0
    peak = 0
    mutex = Mutex.new
    tuner = Temporalio::Worker::Tuner.create_fixed(nexus_slots: slots)
    handler = NexusRPC::SyncOperationHandler.new do |_context, input|
      mutex.synchronize do
        active += 1
        peak = [peak, active].max
      end
      started << input
      release.pop
      mutex.synchronize { active -= 1 }
      input
    end
    poller_behavior = Temporalio::Worker::PollerBehavior::SimpleMaximum.new(slots)
    with_nexus_worker(handler, tuner:, nexus_task_poller_behavior: poller_behavior) do |endpoint|
      execute_workflow(ParallelOperationsWorkflow, endpoint, count) do |handle|
        Timeout.timeout(10) { slots.times { started.pop } }
        assert_equal(slots, mutex.synchronize { active })
        count.times { release << true }
        assert_equal (0...count).to_a, handle.result
        assert_equal slots, peak
      ensure
        count.times { release << true }
      end
    end
  end

  def test_twenty_four_parallel_operations_overlap_twenty_handlers
    count = 24
    barrier = 20
    started = Queue.new
    release = Queue.new
    # Pollers reserve slots before matching, so leave capacity for idle polls.
    tuner = Temporalio::Worker::Tuner.create_fixed(nexus_slots: count * 2)
    handler = NexusRPC::SyncOperationHandler.new do |_context, input|
      started << input
      release.pop
      input
    end
    poller_behavior = Temporalio::Worker::PollerBehavior::SimpleMaximum.new(count)
    with_nexus_worker(handler, tuner:, nexus_task_poller_behavior: poller_behavior) do |endpoint|
      execute_workflow(ParallelOperationsWorkflow, endpoint, count) do |handle|
        inputs = Timeout.timeout(10) { Array.new(barrier) { started.pop } }
        assert_equal barrier, inputs.uniq.size
        count.times { release << true }
        assert_equal (0...count).to_a, handle.result
      ensure
        count.times { release << true }
      end
    end
  end

  def test_completion_failure_logs_without_stranding_handler
    output = StringIO.new
    logger = Logger.new(output)
    handler = NexusRPC::SyncOperationHandler.new { |_context, input| input }
    worker = Temporalio::Worker.new(client: env.client, task_queue: SecureRandom.uuid,
                                    nexus_services: [service_for(handler)], logger:)
    worker._bridge_worker.define_singleton_method(:async_complete_nexus_task) do |_bytes, queue|
      queue << [RuntimeError.new('completion rejected')]
    end
    dispatcher = Temporalio::Internal::Worker::NexusWorker.new(worker)
    request = Temporalio::Api::Nexus::V1::Request.new(
      start_operation: Temporalio::Api::Nexus::V1::StartOperationRequest.new(service: 'review', operation: 'run')
    )
    task = Temporalio::Internal::Bridge::Api::Nexus::NexusTask.new(
      task: Temporalio::Api::WorkflowService::V1::PollNexusTaskQueueResponse.new(task_token: 'rejected', request:)
    )
    dispatcher.handle_task(task.to_proto)
    Timeout.timeout(5) { dispatcher.wait_all_complete }
    assert_includes output.string, 'Failed to send Nexus task completion'
    assert_includes output.string, 'completion rejected'
  end

  def test_custom_nexus_slot_supplier_with_autoscaling_pollers
    supplier = TrackingSlotSupplier.new
    fixed = Temporalio::Worker::Tuner::SlotSupplier::Fixed.new(10)
    resource_tuner = Temporalio::Worker::Tuner.create_resource_based(target_memory_usage: 0.5, target_cpu_usage: 0.5)
    tuner = Temporalio::Worker::Tuner.new(
      workflow_slot_supplier: resource_tuner.workflow_slot_supplier,
      activity_slot_supplier: fixed, local_activity_slot_supplier: fixed,
      nexus_slot_supplier: supplier
    )
    poller_behavior = Temporalio::Worker::PollerBehavior::Autoscaling.new(initial: 2)
    handler = NexusRPC::SyncOperationHandler.new { |_context, input| input }
    with_nexus_worker(handler, tuner:, nexus_task_poller_behavior: poller_behavior) do |endpoint|
      assert_equal 'value', execute_workflow(CallOperationWorkflow, endpoint)
    end
    events = []
    events << supplier.events.pop until supplier.events.empty?
    assert(events.any? do |event|
      event.is_a?(Temporalio::Worker::Tuner::SlotSupplier::Custom::ReserveContext) && event.slot_type == :nexus
    end)
    assert(events.any? do |event|
      event.is_a?(Temporalio::Worker::Tuner::SlotSupplier::Custom::SlotInfo::Nexus) &&
        event.service == 'review' && event.operation == 'run'
    end)
  end

  private

  def service_for(handler)
    NexusRPC::ServiceHandler.new(
      definition: NexusRPC::ServiceDefinition.new(
        name: 'review', operations: [NexusRPC::OperationDefinition.new(name: 'run')]
      ), handlers: { 'run' => handler }
    )
  end

  def with_nexus_worker(handler, client: env.client, **options)
    task_queue = "nexus-review-#{SecureRandom.uuid}"
    endpoint = env.server.create_nexus_endpoint(name: task_queue, task_queue:)
    worker = Temporalio::Worker.new(client:, task_queue:, nexus_services: [service_for(handler)], **options)
    worker.run { yield task_queue, worker }
  ensure
    env.server.delete_nexus_endpoint(endpoint) if endpoint
  end

  def operation_failure(endpoint, operation: 'run', service: 'review')
    error = assert_raises(Temporalio::Error::WorkflowFailedError) do
      execute_workflow(CallOperationWorkflow, endpoint, operation, 'value', { 'service' => service })
    end
    assert_instance_of Temporalio::Error::NexusOperationError, error.cause
    error.cause.cause
  end
end
