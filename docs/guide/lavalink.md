# Run alongside Lavalink

aerolink does not have to replace Lavalink completely. Register both nodes in the same client and split the work:

| Node | Use it for |
|---|---|
| **aerolink** | Radio, Icecast and AzuraCast streams (`http(s)`): one upstream per URL, Opus passthrough, shared transcoding |
| **Lavalink** | Everything aerolink cannot do: YouTube and other plugin sources, seek, filters |

The client distributes new players by load. To keep radio streams on aerolink, select the node explicitly for those tracks
in your bot (for example through a preferred node) instead of letting the client choose freely. If a node fails, the client
switches to another one as usual.

::: tip Compare before you switch
Run one aerolink node next to Lavalink with a few test guilds and compare CPU and memory (`GET /v4/stats`, `docker stats`)
before moving everything over.
:::
