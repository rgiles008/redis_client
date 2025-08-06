# RedisClient

This is a redis client using a state machine and queued requests
using a socket pool.

## Test it out

1. pull down this project
2. run `mix deps.get`
3. start iex `iex -S mix`
4. create a client
   ```elixir
   iex> {:ok, client} = RedisClient.start_link(host: ~c"localhost", port: 6379)
   {:ok, <SOME PID>}
   ```
5. run some commands
   ```elixir
   iex> RedisClient.command(client, ["SET", "somekey", "it works!"])
   {:ok, "OK"}

   iex> RedisClient.command(client, ["GET", "somekey"])
   {:ok, "it works!"}
   ```

