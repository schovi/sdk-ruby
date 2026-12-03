# Nexus RPC snapshot

Source: https://github.com/schovi/nexus-sdk-ruby commit `84466babce197ded53ba9239bfce45cd5de1d046`.
License: MIT, copyright 2026 David Schovanec. Contact: `david@schovi.cz`.

This directory copies the gem's Ruby source, RBS, gemspec, license, README, and changelog.
The SDK development Gemfile resolves `nexus-rpc` from this committed path.
A clean SDK clone does not need an unpublished RubyGems release or a sibling repository.

Applications must pin their own `nexus-rpc` git source alongside the SDK source.
See the SDK README's fork installation section for the two-gem Gemfile example.

The source repository is hosted at https://github.com/schovi/nexus-sdk-ruby for now. Its intended future home is the [nexus-rpc](https://github.com/nexus-rpc) GitHub organization, next to the other Nexus SDKs. This snapshot does not assign the gem name to an organization.
When refreshing this copy, update all source files and the commit recorded above together.
