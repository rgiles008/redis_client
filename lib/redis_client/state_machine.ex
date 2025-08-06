defmodule RedisClient.StateMachine do
  @behaviour :gen_statem

  alias RedisClient.RESP
  require Logger

  @backoff_time 1_000
  defstruct [:host, :port, :socket, :continuation, queue: :queue.new()]

  def start_link(options) do
    :gen_statem.start_link(__MODULE__, options, _gen_statem_options = [])
  end

  @impl :gen_statem
  def callback_mode, do: [:state_functions, :state_enter]

  @impl :gen_statem
  def init(options) do
    if registry = options[:registry_name] do
      {:ok, _} = Registry.register(registry, :client, :no_value)
    end

    data = %__MODULE__{
      host: Keyword.fetch!(options, :host),
      port: Keyword.fetch!(options, :port)
    }

    actions = [{:next_event, :internal, :connect}]
    {:ok, :disconnected, data, actions}
  end

  def disconnected(:internal, :connect, data) do
    options = [:binary, active: :once]

    case :gen_tcp.connect(data.host, data.port, options, 5000) do
      {:ok, socket} ->
        data = %__MODULE__{data | socket: socket}
        {:next_state, :connected, data}

      {:error, reason} ->
        Logger.error("Failed to connect: #{:inet.format_error(reason)}")

        jitter = div(Enum.random(-@backoff_time..@backoff_time), 2)
        backoff_time = @backoff_time + jitter

        timer_action = {{:timeout, :reconnect}, backoff_time, nil}
        {:keep_state_and_data, [timer_action]}
    end
  end

  def disconnected({:timeout, :reconnect}, nil, _) do
    actions = [{:next_event, :internal, :connect}]
    {:keep_state_and_data, actions}
  end

  def disconnected({:call, from}, {:command, _}, _) do
    actions = [{:reply, from, {:error, :disconnected}}]
    {:keep_state_and_data, actions}
  end

  def command(pid, command, timeout \\ 5000) do
    :gen_statem.call(pid, {:command, command}, timeout)
  end

  def connected({:call, from}, {:command, command}, data) do
    :ok = :gen_tcp.send(data.socket, RESP.encode(command))
    data = update_in(data.queue, &:queue.in(from, &1))
    {:keep_state, data}
  end

  def connected(:enter, _old_state = :disconnected, _) do
    actions = [{{:timeout, :reconnect}, :cancel}]
    {:keep_state_and_data, actions}
  end
 end
