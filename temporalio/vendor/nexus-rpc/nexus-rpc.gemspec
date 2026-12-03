# frozen_string_literal: true

require_relative 'lib/nexus_rpc'

Gem::Specification.new do |spec|
  spec.name = 'nexus-rpc'
  spec.version = NexusRPC::VERSION
  spec.summary = 'Pure Ruby Nexus RPC definitions and handler contracts'
  spec.description = 'Transport-independent Ruby contracts for Nexus services, operation handlers, errors, and links.'
  spec.authors = ['David Schovanec']
  spec.email = ['david@schovi.cz']
  spec.license = 'MIT'
  spec.homepage = 'https://github.com/schovi/nexus-sdk-ruby'
  spec.metadata = {
    'source_code_uri' => 'https://github.com/schovi/nexus-sdk-ruby',
    'changelog_uri' => 'https://github.com/schovi/nexus-sdk-ruby/blob/main/CHANGELOG.md',
    'documentation_uri' => 'https://github.com/nexus-rpc/api/blob/main/SPEC.md',
    'rubygems_mfa_required' => 'true'
  }
  spec.required_ruby_version = '>= 3.2'
  spec.files = Dir['lib/**/*.rb', 'sig/**/*.rbs', 'README.md', 'LICENSE', 'CHANGELOG.md']
  spec.require_paths = ['lib']
end
