# frozen_string_literal: true

require 'temporalio/nexus'
require 'test'

class NexusWorkflowTokenTest < Test
  def test_round_trip
    token = Temporalio::Internal::Nexus::WorkflowToken.encode(namespace: 'test', workflow_id: 'workflow/日本語')
    assert_equal({ 't' => 1, 'ns' => 'test', 'wid' => 'workflow/日本語' },
                 Temporalio::Internal::Nexus::WorkflowToken.decode(token))
    refute_match(%r{[=+/]}, token)
  end

  def test_workflow_links_decode_path_components_and_skip_integer_overflow
    workflow_id = 'business id/日本語'
    url = "temporal:///namespaces/test/workflows/#{ERB::Util.url_encode(workflow_id)}/run/history?" \
          'eventID=3&eventType=NexusOperationScheduled&referenceType=EventReference'
    link = NexusRPC::Link.new(url: url, type: 'temporal.api.common.v1.Link.WorkflowEvent')
    converted = Temporalio::Internal::Nexus::WorkflowToken.link_to_proto(link)
    assert_equal workflow_id, converted.workflow_event.workflow_id
    assert_equal 3, converted.workflow_event.event_ref.event_id
    assert_equal :EVENT_TYPE_NEXUS_OPERATION_SCHEDULED, converted.workflow_event.event_ref.event_type
    refute_includes url, '+'
    overflow = NexusRPC::Link.new(url: url.sub('eventID=3', 'eventID=18446744073709551616'), type: link.type)
    assert_raises(ArgumentError) { Temporalio::Internal::Nexus::WorkflowToken.link_to_proto(overflow) }
  end

  def test_invalid_tokens
    ['', '=', 'e30', 'bnVsbA', 'W10'].each do |token|
      assert_raises(ArgumentError) { Temporalio::Internal::Nexus::WorkflowToken.decode(token) }
    end
    [{ t: 2, ns: 'test', wid: 'workflow' }, { t: 1, ns: 'test', wid: '' },
     { t: 1, ns: 'test', wid: 'workflow', v: 1 }, { t: 1, ns: 1, wid: 'workflow' }].each do |details|
      token = Base64.urlsafe_encode64(JSON.generate(details), padding: false)
      assert_raises(ArgumentError) { Temporalio::Internal::Nexus::WorkflowToken.decode(token) }
    end
  end
end
