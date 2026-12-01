# frozen_string_literal: true

require 'base64'
require 'json'
require 'temporalio/api'
require 'uri'

module Temporalio
  module Internal
    module Nexus
      # Temporal's base64url JSON workflow operation token.
      module WorkflowToken
        def self.link_to_proto(link)
          raise ArgumentError, 'Unsupported link type' unless link.type == 'temporal.api.common.v1.Link.WorkflowEvent'

          uri = URI.parse(link.url)
          match = %r{\A/namespaces/([^/]+)/workflows/([^/]+)/([^/]+)/history\z}.match(uri.path)
          unless uri.scheme == 'temporal' && uri.host.to_s.empty? && match
            raise ArgumentError,
                  'Invalid workflow event link'
          end

          namespace, workflow_id, run_id = match.captures.map { |value| URI::DEFAULT_PARSER.unescape(value.to_s) }
          query = URI.decode_www_form(uri.query || '').to_h
          event_type = query.fetch('eventType').gsub(/([a-z])([A-Z])/, '\\1_\\2').upcase
          event_type = "EVENT_TYPE_#{event_type}" unless event_type.start_with?('EVENT_TYPE_')
          event_type = Api::Enums::V1::EventType.const_get(event_type)
          event = Api::Common::V1::Link::WorkflowEvent.new(namespace: namespace, workflow_id: workflow_id,
                                                           run_id: run_id)
          case query.fetch('referenceType', 'EventReference')
          when 'EventReference'
            event.event_ref = Api::Common::V1::Link::WorkflowEvent::EventReference.new(
              event_id: Integer(query.fetch('eventID')), event_type: event_type
            )
          when 'RequestIdReference'
            event.request_id_ref = Api::Common::V1::Link::WorkflowEvent::RequestIdReference.new(
              request_id: query.fetch('requestID'), event_type: event_type
            )
          else
            raise ArgumentError, 'Unsupported workflow event reference'
          end
          Api::Common::V1::Link.new(workflow_event: event)
        rescue KeyError, NameError, RangeError => e
          raise ArgumentError, e.message
        end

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
