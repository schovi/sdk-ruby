# frozen_string_literal: true

require 'stringio'
require 'temporalio/internal/worker/nexus_worker'
require 'temporalio/nexus'
require 'temporalio/worker'
require 'test'

class NexusTaskCompletionTest < Test
  class BrokenDataConverter < Temporalio::Converters::DataConverter
    def to_failure(_error)
      raise NotImplementedError, 'failure conversion unavailable'
    end
  end

  def test_non_standard_error_submits_internal_failure_with_cause
    handler = NexusRPC::SyncOperationHandler.new { raise NotImplementedError, 'handler missing' }
    with_dispatcher(handler) do |dispatcher, completions, _output|
      dispatcher.execute_task(task_for, Temporalio::Cancellation.new)

      assert_equal 1, completions.size
      completion = completions.pop
      assert_equal 'task-token', completion.task_token
      assert_equal :failure, completion.status
      assert_equal 'INTERNAL', completion.failure.nexus_handler_failure_info.type
      assert_equal 'handler missing', completion.failure.cause.message
      assert_equal 'NotImplementedError', completion.failure.cause.application_failure_info.type
      refute_empty completion.failure.cause.stack_trace
    end
  end

  def test_broken_failure_converter_submits_raw_internal_failure_once
    handler = NexusRPC::SyncOperationHandler.new { raise 'handler failed' }
    with_dispatcher(handler, data_converter: BrokenDataConverter.new) do |dispatcher, completions, output|
      dispatcher.execute_task(task_for, Temporalio::Cancellation.new)

      assert_equal 1, completions.size
      completion = completions.pop
      assert_equal :failure, completion.status
      assert_equal 'INTERNAL', completion.failure.nexus_handler_failure_info.type
      assert_equal 'Failed to convert Nexus handler error', completion.failure.message
      assert_includes output.string, 'failure conversion unavailable'
    end
  end

  def test_bridge_failure_logs_and_releases_tasks_without_pool_exception
    handler = NexusRPC::SyncOperationHandler.new { |_context, input| input }
    with_dispatcher(handler, bridge_error: RuntimeError.new('completion rejected')) do |dispatcher, completions, output|
      _stdout, stderr = safe_capture_io do
        %w[first second].each do |token|
          dispatcher.handle_task(task_for(token: token).to_proto)
          Timeout.timeout(5) { dispatcher.wait_all_complete }
        end
      end

      assert_empty stderr
      assert_equal 2, completions.size
      assert_equal %w[first second], [completions.pop.task_token, completions.pop.task_token]
      assert_equal 2, output.string.scan('Failed to send Nexus task completion').size
      assert_includes output.string, 'completion rejected'
    end
  end

  def test_unknown_request_submits_not_implemented_failure
    handler = NexusRPC::SyncOperationHandler.new { flunk 'Unknown requests must not invoke a handler' }
    with_dispatcher(handler) do |dispatcher, completions, _output|
      dispatcher.execute_task(task_for(request: Temporalio::Api::Nexus::V1::Request.new), Temporalio::Cancellation.new)

      assert_equal 1, completions.size
      completion = completions.pop
      assert_equal :failure, completion.status
      assert_equal 'NOT_IMPLEMENTED', completion.failure.nexus_handler_failure_info.type
    end
  end

  def test_invalid_inbound_links_are_skipped_and_logged
    handler = NexusRPC::SyncOperationHandler.new { |context, _input| context.inbound_links.map(&:url) }
    request = start_request
    links = [
      Temporalio::Api::Nexus::V1::Link.new(url: 'http://[invalid', type: 'example.Link'),
      Temporalio::Api::Nexus::V1::Link.new(url: '/relative', type: 'example.Link'),
      Temporalio::Api::Nexus::V1::Link.new(url: 'https://example.com', type: 'example.Link')
    ]
    request.start_operation.links.replace(links)
    with_dispatcher(handler) do |dispatcher, completions, output|
      dispatcher.execute_task(task_for(request: request), Temporalio::Cancellation.new)

      assert_equal 1, completions.size
      completion = completions.pop
      assert_equal :completed, completion.status
      payload = completion.completed.start_operation.sync_success.payload
      assert_equal ['https://example.com'], Temporalio::Converters::DataConverter.default.from_payload(payload)
      assert_equal 2, output.string.scan('Ignoring invalid Nexus link:').size
    end
  end

  def test_invalid_payload_submits_non_retryable_bad_request
    handler = NexusRPC::SyncOperationHandler.new { flunk 'Invalid payloads must not reach a handler' }
    request = start_request
    request.start_operation.payload = Temporalio::Api::Common::V1::Payload.new(
      metadata: { 'encoding' => 'json/plain' }, data: '{'
    )
    with_dispatcher(handler) do |dispatcher, completions, _output|
      dispatcher.execute_task(task_for(request: request), Temporalio::Cancellation.new)

      assert_equal 1, completions.size
      completion = completions.pop
      assert_equal :failure, completion.status
      assert_equal 'BAD_REQUEST', completion.failure.nexus_handler_failure_info.type
      assert_equal :NEXUS_HANDLER_ERROR_RETRY_BEHAVIOR_NON_RETRYABLE,
                   completion.failure.nexus_handler_failure_info.retry_behavior
    end
  end

  private

  def with_dispatcher(handler, data_converter: Temporalio::Converters::DataConverter.default, bridge_error: nil)
    service = NexusRPC::ServiceHandler.new(
      definition: NexusRPC::ServiceDefinition.new(
        name: 'completion', operations: [NexusRPC::OperationDefinition.new(name: 'run')]
      ), handlers: { 'run' => handler }
    )
    output = StringIO.new
    worker = Temporalio::Worker.new(
      client: env.reconnect_client(data_converter: data_converter), task_queue: SecureRandom.uuid,
      nexus_services: [service], logger: Logger.new(output)
    )
    completions = Queue.new
    worker._bridge_worker.define_singleton_method(:async_complete_nexus_task) do |bytes, queue|
      completions << Temporalio::Internal::Bridge::Api::Nexus::NexusTaskCompletion.decode(bytes)
      queue << [bridge_error]
    end
    yield Temporalio::Internal::Worker::NexusWorker.new(worker), completions, output
  end

  def start_request
    Temporalio::Api::Nexus::V1::Request.new(
      start_operation: Temporalio::Api::Nexus::V1::StartOperationRequest.new(
        service: 'completion', operation: 'run', request_id: 'request-id',
        payload: Temporalio::Converters::DataConverter.default.to_payload('input')
      )
    )
  end

  def task_for(request: start_request, token: 'task-token')
    Temporalio::Internal::Bridge::Api::Nexus::NexusTask.new(
      task: Temporalio::Api::WorkflowService::V1::PollNexusTaskQueueResponse.new(task_token: token, request: request)
    )
  end
end
