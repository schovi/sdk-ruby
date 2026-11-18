# frozen_string_literal: true

require 'temporalio/client'
require 'test'

class ClientNexusStartTest < Test
  def test_callback_links_and_request_id
    # @type self: ClientNexusStartTest
    callback = Temporalio::Api::Common::V1::Callback.new(
      nexus: Temporalio::Api::Common::V1::Callback::Nexus.new(url: 'http://localhost/callback',
                                                              header: { 'key' => 'value' })
    )
    link = Temporalio::Api::Common::V1::Link.new
    request = capture_start(completion_callbacks: [callback], links: [link], request_id: 'nexus-request')
    assert_equal [callback], request.completion_callbacks.to_a
    assert_equal [link], request.links.to_a
    assert_equal 'nexus-request', request.request_id
  end

  def test_defaults
    # @type self: ClientNexusStartTest
    request = capture_start
    assert_empty request.completion_callbacks
    assert_empty request.links
    refute_empty request.request_id
    refute_equal request.request_id, capture_start.request_id
  end

  def capture_start(**options)
    client = Temporalio::Client.connect('localhost:7233', 'test', lazy_connect: true)
    captured = []
    client.workflow_service.define_singleton_method(:start_workflow_execution) do |request, **_options|
      captured << request
      Temporalio::Api::WorkflowService::V1::StartWorkflowExecutionResponse.new(run_id: 'run')
    end
    client.start_workflow('workflow', id: 'id', task_queue: 'queue', **options)
    captured.fetch(0)
  end
end
