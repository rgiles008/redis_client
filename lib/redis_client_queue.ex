defmodule RedisClientQueued do
  use GenServer
  alias RedisClient.RESP

  require Logger

  def start_link(options) do
    GenServer.start_link(__MODULE__, options)
  end

  def command(client, command) do
    case GenServer.call(client, :checkout) do
      {:ok, socket} ->
        result =
          with :ok <- :gen_tcp.send(socket, RESP.encode(command)),
               {:ok, data} <- receive_response(socket, &RESP.decode/1) do
            {:ok, data}
          else
            {:error, reason} -> {:error, reason}
          end

        GenServer.call(client, :checkin)
        result

      {:error, reason} ->
        {:error, reason}
    end
  end

  defp receive_response(socket, continuation) do
    case :gen_tcp.recv(socket, 0, 5000) do
      {:ok, data} ->
        case continuation.(data) do
          {:ok, response, _rest = ""} ->
            {:ok, response}

          {:continuation, new_continuation} ->
            receive_response(socket, new_continuation)
        end

      {:error, reason} ->
        {:error, reason}
    end
  end

  defstruct [:host, :port, :socket, :caller_monitor, queue: :queue.new()]

  @impl true
  def init(options) do
    initial_state = %__MODULE__{
      host: Keyword.fetch!(options, :host),
      port: Keyword.fetch!(options, :port)
    }

    {:ok, initial_state, {:continue, :connect}}
  end

  @impl true
  def handle_continue(:connect, %__MODULE__{} = state) do
    tcp_options = [:binary, active: :once]

    case :gen_tcp.connect(state.host, state.port, tcp_options, 5000) do
      {:ok, socket} ->
        state = %__MODULE__{state | socket: socket}
        state = checkout_if_waiting(state)
        {:noreply, state}

      {:error, reason} ->
        Logger.error("Failed to connect: #{:inet.format_error(reason)}")
        Process.send_after(self(), :reconnect, 1000)
        {:noreply, state}
    end
  end

  @impl true
  def handle_info(message, state)

  def handle_info(
        {:tcp_closed, socket},
        %__MODULE__{socket: socket} = state
      ) do
    state = flush_queue(state)
    Process.send_after(self(), :reconnect, 1000)
    {:noreply, %__MODULE__{state | socket: nil}}
  end

  def handle_info(
        {:tcp_error, socket, _reason},
        %__MODULE__{socket: socket} = state
      ) do
    state = flush_queue(state)
    Process.send_after(self(), :reconnect, 1000)
    {:noreply, %__MODULE__{state | socket: nil}}
  end

  def handle_info(:reconnect, state) do
    {:noreply, state, {:continue, :connect}}
  end

  def handle_info(
        {:DOWN, ref, _, _, _},
        %__MODULE__{caller_monitor: ref} = state
      ) do
    Logger.debug("Current caller died before checking in")
    :gen_tcp.close(state.socket)
    state = %__MODULE__{state | socket: nil, caller_monitor: nil}
    {:noreply, state, {:continue, :connect}}
  end

  @impl true
  def handle_call(request, from, state)

  def handle_call(:checkout, _from, %__MODULE__{socket: nil} = state) do
    {:reply, {:error, :not_connected}, state}
  end

  def handle_call(:checkout, from, %__MODULE__{} = state) do
    state = update_in(state.queue, &:queue.in(from, &1))

    state = checkout_if_waiting(state)
    {:noreply, state}
  end

  def handle_call(:checkin, _from, %__MODULE__{} = state) do
    Process.demonitor(state.caller_monitor, [:flush])
    state = %__MODULE__{state | caller_monitor: nil}
    state = checkout_if_waiting(state)
    {:reply, :ok, state}
  end

  defp checkout_if_waiting(%__MODULE__{caller_monitor: ref} = state) when is_reference(ref) do
    state
  end

  defp checkout_if_waiting(%__MODULE__{} = state) do
    case :queue.out(state.queue) do
      {:empty, _empty_queue} ->
        state

      {{:value, {pid, _ref} = from}, new_queue} ->
        ref = Process.monitor(pid)
        :ok = :inet.setopts(state.socket, active: false)
        GenServer.reply(from, {:ok, state.socket})
        %__MODULE__{state | queue: new_queue, caller_monitor: ref}
    end
  end

  defp flush_queue(state) do
    Enum.each(:queue.to_list(state.queue), fn from ->
      GenServer.reply(from, {:error, :disconnected})
    end)

    %__MODULE__{state | queue: :queue.new()}
  end
end
