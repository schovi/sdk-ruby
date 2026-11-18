# frozen_string_literal: true

require 'temporalio/internal/nexus/workflow_token'
require 'test'

class NexusWorkflowTokenTest < Test
  def test_round_trip
    token = Temporalio::Internal::Nexus::WorkflowToken.encode(namespace: 'test', workflow_id: 'workflow/日本語')
    assert_equal({ 't' => 1, 'ns' => 'test', 'wid' => 'workflow/日本語' },
                 Temporalio::Internal::Nexus::WorkflowToken.decode(token))
    refute_match(%r{[=+/]}, token)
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
