# frozen_string_literal: true

require 'base64'
require 'json'

module Temporalio
  module Internal
    module Nexus
      # Temporal's base64url JSON workflow operation token.
      module WorkflowToken
        def self.encode(namespace:, workflow_id:)
          Base64.urlsafe_encode64(JSON.generate({ t: 1, ns: namespace, wid: workflow_id }), padding: false)
        end

        def self.decode(token)
          raise ArgumentError, 'Invalid workflow operation token' unless /\A[A-Za-z0-9_-]+\z/.match?(token)

          details = JSON.parse(Base64.urlsafe_decode64(token))
          unless details.is_a?(Hash) && details['t'] == 1 &&
                 [nil, 0].include?(details['v']) && details['ns'].is_a?(String) &&
                 details['wid'].is_a?(String) && !details['wid'].empty? &&
                 (details['rid'].nil? || details['rid'].is_a?(String))
            raise ArgumentError, 'Invalid workflow operation token'
          end

          details
        rescue JSON::ParserError
          raise ArgumentError, 'Invalid workflow operation token'
        end
      end
    end
  end
end
