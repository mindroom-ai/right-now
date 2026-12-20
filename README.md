# Right now

Right now adds a short-lived personal status to MindRoom so selected agents can adapt how they help without changing their normal instructions.
Use it with the [Right now client plugin](https://github.com/mindroom-ai/right-now-client-plugin) for MindRoom Chat to edit your note, choose recipients, and see private renditions and confirmed receipts.

## Install and configure

Use a reviewed MindRoom source build with plugin API 1.73 or a compatible newer API, and a compatible MindRoom Chat build for the companion plugin.
These host interfaces are not assumed to be available in published releases yet.
After reviewing the plugin source, replace `YOUR_REVIEWED_REF` with an exact commit and use your MindRoom config path:

```sh
mindroom plugins install 'mindroom-ai/right-now@YOUR_REVIEWED_REF' --path /path/to/config.yaml
```

The command checks compatibility and vendors the files as `plugins/right-now` under your config directory without enabling the plugin.
Runtime data lives in a different `plugins/right-now` directory under MindRoom's runtime storage root.
Keep the config directory and the runtime storage root separate so these paths do not overlap.
Add an entry like this to your existing `plugins` list in `config.yaml`; the path is relative to the config directory:

```yaml
plugins:
  - path: plugins/right-now
    settings:
      eligible:
        - agent: helper
          user_id: '@mindroom_helper:example.org'
          models: [default]
```

Replace the example with an existing agent key, its exact Matrix user ID, and explicit aliases from your configured `models`.
Only list agents and model routes you trust with the note and reply content.
The server checks the agent identity, access and AI policy and only offers supported `openai` provider routes to `api.openai.com` or an explicitly configured loopback endpoint with a port.
An empty eligibility list or an unselected recipient still lets the owner edit their note in the client but does not grant conversational access to it.

## Use and privacy

In the client, set a note such as `Lead with one example.` and select the agent and model pairs that may use it.
You can also send a standalone request such as `Set my status to "Lead with one example." for 30 minutes.` to a selected agent, or ask `Show my status`, `Extend my status by 15 minutes`, or `Clear my status`.
Automatic notes are off by default and, if enabled, can fill an empty status in response to a supported phrase such as `I only have 15 minutes left`.

Conversational controls and private renditions require your own local account, a selected agent on the approved model route, and a verifiably invite-only room with non-public history whose joined members are you and selected agents.
Other people, outstanding invites, or unverifiable room state prevent this use.
Status editor text and private renditions are not posted to Matrix, but any note text you put in a chat message is part of that message and ordinary agent replies remain in Matrix.
Optional isolated model calls can send the current request, native answer, and status text to a selected model service, which may retain data and charge for the extra calls.
Treat model output as fallible, and do not use notes for credentials or sensitive material you would not share with the host or approved provider.

## Disable and remove

Set `enabled: false` on the plugin entry and let MindRoom apply the change before uninstalling.
Disabling a running plugin clears notes, consent, pending receipts, and undo data; this is not a way to pause and restore a status.
If cleanup is interrupted, it must finish before the plugin can serve state again.
Undo is limited to an eligible latest explicit conversation change within its two-minute window.
A later state read can recover a receipt only while its status or undo window is still current and the delivered reply can be verified; private renditions are held in memory and are not recovered after restart.
To uninstall, stop MindRoom, remove the config entry, and delete the vendored `plugins/right-now` directory under the config directory.
Keep the runtime data and its replay fences if any installation still uses or may reuse that storage root.
Clearing a status or uninstalling does not erase prior Matrix messages, backups, or records held by model providers.
MindRoom manages direct client session lifetimes and revocation separately from plugin status and consent.

## License

[MIT](LICENSE).
