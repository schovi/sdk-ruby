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
    request = Temporalio::Internal::Nexus::WorkflowStartOptions.with(
      { completion_callbacks: [callback], links: [link], request_id: 'nexus-request' }
    ) { capture_start }
    assert_equal [callback], request.completion_callbacks.to_a
    assert_equal [link], request.links.to_a
    assert_equal 'nexus-request', request.request_id
  end

  class NestedStartInterceptor
    include Temporalio::Client::Interceptor

    def intercept_client(next_interceptor)
      Outbound.new(next_interceptor)
    end

    class Outbound < Temporalio::Client::Interceptor::Outbound
      def start_workflow(input)
        @client.start_workflow('workflow', id: 'nested', task_queue: 'queue') unless input.workflow_id == 'nested'
        super(input.with(workflow_id: "prefix-#{input.workflow_id}"))
      end

      attr_writer :client
    end
  end

  def test_callback_metadata_does_not_reach_nested_starts
    client = Temporalio::Client.connect('localhost:7233', 'test', lazy_connect: true,
                                                                  interceptors: [NestedStartInterceptor.new])
    outbound = client._impl
    raise 'Unexpected interceptor' unless outbound.is_a?(NestedStartInterceptor::Outbound)

    outbound.client = client
    requests = []
    client.workflow_service.define_singleton_method(:start_workflow_execution) do |request, **_options|
      requests << request
      Temporalio::Api::WorkflowService::V1::StartWorkflowExecutionResponse.new(run_id: 'run')
    end
    callback = Temporalio::Api::Common::V1::Callback.new(
      nexus: Temporalio::Api::Common::V1::Callback::Nexus.new(url: 'http://localhost/callback',
                                                              header: { 'Nexus-Operation-Token' => 'placeholder' })
    )
    Temporalio::Internal::Nexus::WorkflowStartOptions.with(
      { completion_callbacks: [callback], links: [], request_id: 'operation-request' }
    ) { client.start_workflow('workflow', id: 'backing', task_queue: 'queue') }
    nested, backing = requests
    assert_equal 'prefix-nested', nested.workflow_id
    assert_empty nested.completion_callbacks
    refute_equal 'operation-request', nested.request_id
    token = backing.completion_callbacks.first.nexus.header['Nexus-Operation-Token']
    assert_equal 'prefix-backing', Temporalio::Internal::Nexus::WorkflowToken.decode(token).fetch('wid')
    assert_equal 'operation-request', backing.request_id
    assert_nil Temporalio::Internal::Nexus::WorkflowStartOptions.current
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
