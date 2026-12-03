# Connect your bot

aerolink speaks the Lavalink v4 protocol. Any Lavalink v4 client connects as it would to a normal Lavalink server;
only the URI and password change.

| Setting | Value |
|---|---|
| Host / URI | `http://aerolink:2333` (or `ws://…`, depending on the client) |
| Password | the value of `NODE_PASSWORD` |
| Path | `/v4/websocket` (default) |

## Java (lavalink-client)

```java
client.addNode(new NodeOptions.Builder()
        .setName("aerolink")
        .setServerUri("http://aerolink:2333")
        .setPassword(System.getenv("AEROLINK_PASSWORD"))
        .build());
```

aerolink is tested with the Java [lavalink-client](https://github.com/lavalink-devs/lavalink-client). Other v4 clients
(Lavalink4J, Shoukaku, Wavelink, …) should work as long as they only use the [supported features](/reference/supported);
there are no tests for them yet.

## Playing a stream

Load a stream with `/v4/loadtracks?identifier=https://…` and give the returned `encoded` value to the player, exactly like with
Lavalink. Reconnect, resume and node switching of your client work unchanged.

::: warning Track encoding
The `encoded` value is aerolink's own format and cannot be exchanged with tracks from Lavalink.
:::

## Voice channel bitrate

If your bot knows the bitrate of the voice channel, it can append `#br=<kbit/s>` to the stream URL. The node then encodes
that variant at the channel bitrate (for example 64 instead of 128 kbit/s), which saves upload bandwidth per guild. The
fragment is never sent to the stream server, and a value at or above `OPUS_BITRATE` is ignored.
