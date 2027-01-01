defmodule Trellis do
  @moduledoc """
  Embedded Trellis for Elixir: define streaming transforms over Postgres
  tables from the BEAM, through the `trellis` Rust crate itself
  (`docs/decisions/0010-embeddable-clients.md`).

  The surface mirrors the Rust crate's `BlockingTrellis`:

  - **Lifecycle:** `connect/1`, `migrate/1`, `config/1`, `shutdown/1`, and
    `start_link/1` for a handle a supervisor owns.
  - **Every statement form:** `apply/2` runs one statement of Trellis's
    grammar (`TRANSFORM`, `PAUSE TRANSFORM`, `RESUME TRANSFORM`,
    `DROP TRANSFORM`, `ALTER TRANSFORM`) and reports what it did as a `t:Trellis.Applied.t/0`.
    `define/2` is the one guarded convenience: an `apply/2` that refuses
    anything but a `TRANSFORM` statement before applying it.
  - **Reads:** `status/2`, `definitions/1`, and for schema dumps
    `schema_dump/1` and `filter_schema_dump/2` (and
    `dump_definitions_sql/1`, the older format).
  - **Quarantine:** `quarantined/1`, `quarantine_status/2`,
    `sample_quarantined/3`, `poisoned_since/2`. Pausing and resuming are
    statements: `apply(trellis, "RESUME TRANSFORM order_totals.total")`.
  - **Operations:** `request_backfill/2`, `detect_capture_disruptions/1`,
    `has_live_drain_workers/1`,
    `has_live_staging_worker/1`, the read-your-writes pair
    `watermark_token/1` and `await_converged/3`, and the audit
    `self_check/3`, a background job that `self_check_job/2` reads back.
  - **Leaving:** `rollback/2` and `uninstall/1`, each with a `_plan`
    variant that changes nothing.
  - **Observability:** `Trellis.Metrics.render_prometheus/0` for a scrape
    route the host serves, and `Trellis.LogBridge`, which forwards the
    engine's log lines to `Logger` from the moment `:trellis_pg` starts.

      # A deploy's migration step: the defaults run nothing in the background.
      {:ok, migrator} = Trellis.connect(url: "postgres://localhost/app")
      :ok = Trellis.migrate(migrator)
      :ok = Trellis.shutdown(migrator)

      # The app, once migrated. The staging worker reads the catalog as it
      # starts, so a `staging: true` handle can't connect before `migrate/1`.
      {:ok, trellis} = Trellis.connect(url: "postgres://localhost/app", staging: true, drain_threads: 2)
      {:ok, "public.widget_prices"} = Trellis.define(trellis, "TRANSFORM widget_prices FROM widgets SELECT price AS price")
      {:ok, %Trellis.Status{status: :live}} = Trellis.status(trellis, "widget_prices")
      :ok = Trellis.shutdown(trellis)

  Every function here blocks the calling process until the engine answers,
  and holds no scheduler while it waits: the call is submitted and the
  process waits in a `receive`, so a stuck call costs the process nothing but
  its own wait, and killing the process ends the wait at once. Every call
  returns within 30 seconds (a `:timeout` error if the database is too slow);
  see "Calls" below. Non-bang functions
  return `{:ok, value}` (or `:ok`) and `{:error, %Trellis.Error{}}`; the bang
  variants return the value or raise the `Trellis.Error`.

  ## Conventions

  - Times are `DateTime`s in UTC, at microsecond precision.
  - A transform is named by its target table, bare (`"order_totals"`) or
    qualified as `define/2` returns it (`"public.order_totals"`), in `status/2`,
    `quarantine_status/2`, `sample_quarantined/3`, `release_key/4`,
    `self_check/3` and the `PAUSE`, `RESUME`, `DROP` and `ALTER` statements.
  - A quarantine target is an address string: a transform's name, or
    `"transform.column"` (`"order_totals.total"`, always the bare transform),
    exactly as `quarantined/1` reports it.
  - `sample_quarantined/3`'s cursor and `watermark_token/1`'s token are opaque: pass back what the previous call
    returned.
  - Every atom in a result comes from a closed set allocated when the NIF
    loads; none is ever built from a string the database returned.

  ## One handle per instance

  An instance is one catalog schema in one database (the `:schema` option). A
  handle belongs to one instance, and a VM holds a handle for each instance it
  uses: against different databases, or against different catalog schemas in
  one database. Connect each handle once, at boot, and share it; don't connect
  per request. The handle is shut down when `shutdown/1` is called, or, as a
  backstop, when it is garbage collected.

  Each handle pays for itself. It owns a call pool of up to 20 connections
  (`:max_call_pool_size`; they close after 60 idle seconds) and a small Rust
  runtime (`:worker_threads` threads). A handle with `staging: true` or
  `drain_threads` above `0` also owns a second runtime and a background pool
  sized by those roles (`2N + 6` for a worker at `drain_threads: N`), plus
  connections outside both pools: one for the staging worker while it leads,
  one `LISTEN` shared by its drain threads, and a claim keep-alive and a paged
  drain's session while they are needed.
  Handles share no budget, so size all of them together against the server's
  `max_connections`. Each instance has one staging worker at a time: any number
  of processes may set `staging: true`, and one leads while the rest stand by
  (see `docs/embedding.md`, "Rolling deploys").

  In an application, let a supervisor own each handle: `{Trellis, options}` in
  the supervision tree starts a process that connects the handle as it starts
  and shuts it down when the supervisor stops it (see `start_link/1`). Every
  function here that takes a handle takes that process's name too, and the
  names tell the handles apart:

      # config/runtime.exs
      config :my_app, MyApp.Trellis,
        name: MyApp.Trellis,
        url: System.fetch_env!("DATABASE_URL")

      # lib/my_app/application.ex
      children = [
        MyApp.Repo,
        {Trellis, Application.fetch_env!(:my_app, MyApp.Trellis)},
        MyAppWeb.Endpoint
      ]

      # Anywhere in the app.
      {:ok, status} = Trellis.status(MyApp.Trellis, "widget_prices")

  A second instance in the same database is a second child with its own `:name`
  and `:schema`:

      {Trellis, name: MyApp.Billing, url: url, schema: "billing"}

  ## Calls

  A call returns within 30 seconds, counted from when it is submitted: if the
  database can't answer in time (a lock held by another session, say), the
  server stops what the call started, it rolls back, and it returns
  `{:error, %Trellis.Error{code: :timeout}}`. Heavy work isn't done inside a
  call: `define/2` and `apply/2` register and return, and a caller that
  needs the result polls `status/2`.

  Calls run in parallel, on one handle and across processes: a call stuck on
  a lock doesn't delay another process's `status/2`. A process's own calls
  stay in order, because it waits for each reply. Calls from different
  processes have no order. A process killed during a call leaves the call
  running until it ends or reaches its deadline, and its reply is dropped.

  `shutdown/1` doesn't wait for calls in flight: it cancels them, and each
  of their callers gets a `:validation` error, as a call made after the
  shutdown does.

  `Trellis.Metrics.render_prometheus/0` covers every handle in the VM at once,
  each instance's series labeled `trellis_instance`.

  For the migrations that define transforms, see `Trellis.Migration`.
  """

  # `apply/2` is this module's own; `Kernel.apply/2` is never called here.
  import Kernel, except: [apply: 2]

  alias Trellis.{
    Applied,
    Config,
    DefinitionSummary,
    Error,
    Native,
    PoisonEntry,
    QuarantineEntry,
    SamplePage,
    SelfCheckJob,
    Status
  }

  @enforce_keys [:ref]
  defstruct [:ref]

  @opaque t :: %__MODULE__{ref: reference()}

  @typedoc """
  What every function but `connect/1` takes: a handle `connect/1` returned,
  or the name or pid of a supervised Trellis (`start_link/1`).
  """
  @type trellis :: t() | GenServer.server()

  # A handle, or something `GenServer.call/3` can address. `nil` and the
  # booleans are atoms but never a server's name.
  defguardp is_trellis(trellis)
            when is_struct(trellis, __MODULE__) or is_pid(trellis) or is_tuple(trellis) or
                   (is_atom(trellis) and trellis not in [nil, true, false])

  @typedoc """
  Options for `connect/1`:

  - `:url` (required): the database, as a `postgres://` URL or a libpq
    `key=value` string. Nothing is read from the environment.
  - `:schema`: the schema Trellis keeps its own tables in. Default `"trellis"`.
    Not `"public"`, not `:target_schema`, and not another instance's catalog
    or target schema; `migrate/1` refuses those.
  - `:target_schema`: the schema a bare target table name is created in.
    Default `"public"`.
  - `:staging`: whether this connection runs the staging worker, which
    installs change capture on the source tables and starts each new
    transform's backfill. Any number of connections of an instance may set it:
    one takes the producer lock and leads, the rest stand by and take over when
    it goes away, so a rolling deploy needs no operator step. Default `false`.
  - `:drain_threads`: how many threads apply staged changes to the targets.
    Default `0`.
  - `:worker_threads`: the worker threads of each Rust runtime a handle owns
    (its calls', and its background client's). Default `2`; the
    work is IO, so a small count is enough, and the BEAM has already sized
    its own schedulers to the cores.
  - `:max_call_pool_size`: the most connections the handle's call pool (its
    API calls) opens at once. They open as calls need them and close after 60
    seconds idle. The background client's pool is sized by `:staging` and
    `:drain_threads`, not by this. Default `20`.
  - `:call_pool_wait_timeout_ms`: how long a call waits for a free call-pool
    connection before failing with a `:connectivity` error. Default `30_000`.
  - `:claim_grace_period_ms`: how long the owner version may be silent
    before a standing-by background process of another version claims the
    instance (ADR-0023, rule 6; sized in `docs/embedding.md`). Default
    `600_000` (10 minutes).
  - `:ring_warn_bytes`: the ring size past which `status/2` and
    `ring_status/1` warn (`docs/status-reference.md#ring`); `0` checks no
    size. Report-only. Default `1_073_741_824` (1 GiB).

  The defaults (`staging: false, drain_threads: 0`) run nothing in the
  background, which is right for a web process or a migration run. Some
  connection in the fleet has to set both, or no definition ever leaves
  `:waiting_to_backfill`.
  """
  @type option ::
          {:url, String.t()}
          | {:schema, String.t()}
          | {:target_schema, String.t()}
          | {:staging, boolean()}
          | {:drain_threads, non_neg_integer()}
          | {:worker_threads, pos_integer()}
          | {:max_call_pool_size, pos_integer()}
          | {:call_pool_wait_timeout_ms, non_neg_integer()}
          | {:claim_grace_period_ms, non_neg_integer()}
          | {:ring_warn_bytes, non_neg_integer()}

  # The largest `limit` and `timeout_ms` the engine takes (an `i64` and a
  # `u64` millisecond count); anything larger is refused as `:validation`
  # rather than failing to decode in the NIF.
  @max_limit 9_223_372_036_854_775_807
  @min_job_id -9_223_372_036_854_775_808
  @max_timeout_ms 18_446_744_073_709_551_615

  @defaults %{
    schema: "trellis",
    target_schema: "public",
    staging: false,
    drain_threads: 0,
    worker_threads: 2,
    max_call_pool_size: 20,
    call_pool_wait_timeout_ms: 30_000,
    claim_grace_period_ms: 600_000,
    ring_warn_bytes: 1_073_741_824
  }

  @doc """
  Connects to the database and starts whatever background work `options`
  asks for. See `t:option/0`.
  """
  @spec connect([option()] | %{optional(atom()) => term()}) :: {:ok, t()} | {:error, Error.t()}
  def connect(options) when is_list(options) or is_map(options) do
    with {:ok, options} <- validate_options(Map.new(options)),
         {:ok, ref} <- native(Native.connect(options)) do
      {:ok, %__MODULE__{ref: ref}}
    end
  end

  @doc "Like `connect/1`, but raises `Trellis.Error`."
  @spec connect!([option()] | %{optional(atom()) => term()}) :: t()
  def connect!(options), do: bang(connect(options))

  @typedoc """
  Options for `start_link/1`: every `t:option/0`, plus `:name`, the name to
  register the process under (see `GenServer.start_link/3`). Without one,
  call it by its pid.
  """
  @type start_option :: option() | {:name, GenServer.name()}

  @doc """
  Starts a process that owns a handle: it connects with `options` (see
  `t:start_option/0`) as it starts, and shuts the handle down as its
  supervisor stops it. Put it in a supervision tree as `{Trellis, options}`
  rather than calling this directly.

  Returns `{:error, %Trellis.Error{}}` if the connect fails, so the
  supervisor's start fails with the reason. A `staging: true` process whose
  instance already has a staging worker does not fail: it stands by and takes
  over when the first goes away, so a rolling deploy needs no ordering.

  The process only keeps the handle's lifecycle. A call made through its
  name asks it for the handle and then runs in the caller's own process, so
  callers don't wait on each other. The caller has to be on the process's
  node: a handle works only on the node that connected it, and a call from
  another node returns a `:validation` error.

  `shutdown/1` refuses the process's name: its supervisor stops it, which
  cancels the calls still in flight (their callers get a `:validation`
  error). The child spec gives it 30 seconds to shut down, since the
  background threads have to exit; change it with `Supervisor.child_spec/2`.
  A process killed before it shuts down leaves the handle to be shut down
  when it is garbage collected.
  """
  @spec start_link([start_option()]) :: GenServer.on_start()
  def start_link(options) when is_list(options) do
    if enabled?(), do: Trellis.Owner.start_link(options), else: :ignore
  end

  @doc """
  Whether Trellis is on: `config :trellis_pg, enabled: false` turns it off,
  and the default is `true`. Read from the application's configuration, so
  it is one setting per environment (`config/test.exs` sets it for tests):

      # config/test.exs
      config :trellis_pg, enabled: false

  Off, only the runtime is off:

  - `{Trellis, options}` in a supervision tree starts nothing (its child
    spec's `start_link/1` returns `:ignore`), and the log bridge isn't
    installed. Nothing connects and nothing runs in the background.
  - Nothing is refused at boot.
  - The `Trellis.Migration` helpers, `mix trellis.load` and
    `mix trellis.dump` run as they do when it's on, so migrating builds
    every target. With no worker, definitions stay `waiting_to_backfill`
    and no capture triggers are installed (see `Trellis.Migration`).

  Calls made through a handle that was connected explicitly with
  `connect/1` are not affected.
  """
  @spec enabled?() :: boolean()
  def enabled?, do: Application.get_env(:trellis_pg, :enabled, true) != false

  @doc """
  The child spec `{Trellis, options}` stands for in a supervision tree. Its
  id is the `:name` option, so one tree can hold several. Where Trellis is
  off (`enabled?/0`), starting it returns `:ignore`.
  """
  @spec child_spec([start_option()]) :: Supervisor.child_spec()
  def child_spec(options) when is_list(options) do
    %{
      id: Keyword.get(options, :name, __MODULE__),
      start: {__MODULE__, :start_link, [options]},
      shutdown: 30_000
    }
  end

  @doc """
  Creates or upgrades Trellis's own tables in the configured schema. Safe to
  run on every boot.

  Run it on a handle with the default options, before connecting one that
  runs background work: the staging worker reads Trellis's tables as it
  starts, so a `staging: true` connect to an unmigrated schema fails with a
  `:not_found` error.
  """
  @spec migrate(trellis()) :: :ok | {:error, Error.t()}
  def migrate(trellis) when is_trellis(trellis), do: unit(run(trellis, :migrate, []))

  @doc "Like `migrate/1`, but raises `Trellis.Error`."
  @spec migrate!(trellis()) :: :ok
  def migrate!(trellis), do: bang(migrate(trellis))

  @doc "The configuration `trellis` connected with. See `Trellis.Config`."
  @spec config(trellis()) :: {:ok, Config.t()} | {:error, Error.t()}
  def config(trellis) when is_trellis(trellis) do
    # Read from memory by a NIF that returns the term itself.
    with {:ok, config} <- native(with({:ok, ref} <- handle_ref(trellis), do: Native.config(ref))) do
      {:ok, Config.from_native(config)}
    end
  end

  @doc "Like `config/1`, but raises `Trellis.Error`."
  @spec config!(trellis()) :: Config.t()
  def config!(trellis), do: bang(config(trellis))

  @doc """
  Registers a `TRANSFORM` statement and creates its target table.

  Returns the transform's fully qualified target table once the definition is
  registered and its backfill queued, with the transform at
  `:waiting_to_backfill`; poll `status/2` with the returned name for `:live`.

  Only `TRANSFORM` statements belong here. Any other statement form (`DROP`,
  `PAUSE`, `ALTER`, ...) is refused with a `:validation` error before
  anything is applied, and a statement that doesn't parse is a `:parse` error.
  `apply/2` takes every form.

  Trellis runs this on its own connections, not in the caller's transaction:
  if an enclosing Ecto migration rolls back, the definition stays.
  """
  @spec define(trellis(), String.t()) :: {:ok, String.t()} | {:error, Error.t()}
  def define(trellis, text) when is_trellis(trellis) and is_binary(text) do
    native(run(trellis, :define, [text]))
  end

  @doc "Like `define/2`, but raises `Trellis.Error`."
  @spec define!(trellis(), String.t()) :: String.t()
  def define!(trellis, text), do: bang(define(trellis, text))

  @doc """
  The status of the transform that writes `target_table`, or `nil` if none
  does. `target_table` is either the fully qualified name `define/2` and
  `apply/2` return (`"public.order_totals"`) or the bare table name
  (`"order_totals"`). A qualified name with another schema matches nothing.
  """
  @spec status(trellis(), String.t()) :: {:ok, Status.t() | nil} | {:error, Error.t()}
  def status(trellis, target_table) when is_trellis(trellis) and is_binary(target_table) do
    case native(run(trellis, :status, [target_table])) do
      {:ok, nil} -> {:ok, nil}
      {:ok, status} -> {:ok, Status.from_native(status)}
      {:error, _} = error -> error
    end
  end

  @doc "Like `status/2`, but raises `Trellis.Error`."
  @spec status!(trellis(), String.t()) :: Status.t() | nil
  def status!(trellis, target_table), do: bang(status(trellis, target_table))

  @doc """
  The staging ring as a `Trellis.RingStatus`, without a transform: the same
  reading every `Trellis.Status` carries as `ring`, read from the database on
  each call, so it is right with no Trellis process running. Fields and
  warnings: `docs/status-reference.md#ring`.
  """
  @spec ring_status(trellis()) :: {:ok, Trellis.RingStatus.t()} | {:error, Error.t()}
  def ring_status(trellis) when is_trellis(trellis) do
    case native(run(trellis, :ring_status, [])) do
      {:ok, ring} -> {:ok, Trellis.RingStatus.from_native(ring)}
      {:error, _} = error -> error
    end
  end

  @doc "Like `ring_status/1`, but raises `Trellis.Error`."
  @spec ring_status!(trellis()) :: Trellis.RingStatus.t()
  def ring_status!(trellis), do: bang(ring_status(trellis))

  @doc """
  Runs one statement of Trellis's grammar, whatever its form, and reports
  what it did (see `t:Trellis.Applied.t/0`).

      {:ok, {:transform_defined, "public.order_totals"}} =
        Trellis.apply(trellis, "TRANSFORM order_totals FROM orders SELECT price + tax AS total")

      {:ok, {:resumed, ["order_totals.total"]}} =
        Trellis.apply(trellis, "RESUME TRANSFORM order_totals.total")

  A statement that doesn't parse is a `:parse` error, and nothing is applied.
  Like `define/2`, this runs on Trellis's own connections, not in the
  caller's transaction.

  `{:ok, :unknown}` is a success like any other `{:ok, _}`: the statement
  took effect, and only its outcome is newer than this binding can describe.
  Don't retry it; read the result back with `status/2` or `definitions/1` if
  you need it.
  """
  @spec apply(trellis(), String.t()) :: {:ok, Applied.t()} | {:error, Error.t()}
  def apply(trellis, text) when is_trellis(trellis) and is_binary(text) do
    with {:ok, applied} <- native(run(trellis, :apply, [text])) do
      {:ok, Applied.from_native(applied)}
    end
  end

  @doc "Like `apply/2`, but raises `Trellis.Error`."
  @spec apply!(trellis(), String.t()) :: Applied.t()
  def apply!(trellis, text), do: bang(__MODULE__.apply(trellis, text))

  @doc "Every registered transform definition, oldest first."
  @spec definitions(trellis()) :: {:ok, [DefinitionSummary.t()]} | {:error, Error.t()}
  def definitions(trellis) when is_trellis(trellis) do
    list(run(trellis, :definitions, []), &DefinitionSummary.from_native/1)
  end

  @doc "Like `definitions/1`, but raises `Trellis.Error`."
  @spec definitions!(trellis()) :: [DefinitionSummary.t()]
  def definitions!(trellis), do: bang(definitions(trellis))

  @doc """
  What a schema dump of this instance's database needs, as a map:
  `:pg_dump_args`, the arguments (each one argument, not shell words) that
  leave Trellis's own schema and the 1-1 targets' ledgers out of `pg_dump`,
  and `:appendix`, the SQL to append after the dump. `mix trellis.dump` runs
  `pg_dump --schema-only` with the arguments (and the target schema among its
  `-n` schemas, when it names any), passes the output through
  `filter_schema_dump/2` and appends the appendix.

  The appendix creates a restore queue in the Trellis schema with one row
  per definition: its source, target and `JOIN` table, its text as written,
  its grammar version and its floor. `migrate/1` on a database loaded from
  the file creates Trellis's tables and restores each definition into its
  dumped target, unbuilt; the worker builds them. Both values are the same
  for the same definitions, whatever their history.
  """
  @spec schema_dump(trellis()) ::
          {:ok, %{pg_dump_args: [String.t()], appendix: String.t()}} | {:error, Error.t()}
  def schema_dump(trellis) when is_trellis(trellis) do
    with {:ok, {pg_dump_args, appendix}} <- native(run(trellis, :schema_dump, [])) do
      {:ok, %{pg_dump_args: pg_dump_args, appendix: appendix}}
    end
  end

  @doc "Like `schema_dump/1`, but raises `Trellis.Error`."
  @spec schema_dump!(trellis()) :: %{pg_dump_args: [String.t()], appendix: String.t()}
  def schema_dump!(trellis), do: bang(schema_dump(trellis))

  @typedoc """
  What `rollback/2` or `uninstall/1` drops and empties. `:definitions` are
  the definitions `rollback/2` queues for the earlier release (empty for
  `uninstall/1`); `:above_to` those of them the release named by `:to`
  won't run (every one without `:to`), each with its floor, and a 1-1 one
  is dropped and defined again after rolling forward. `:description` is the
  text the CLI and `mix trellis.rollback` print for confirmation.
  """
  @type leave_plan :: %{
          schema: String.t(),
          captured_tables: [String.t()],
          ledgers: [String.t()],
          targets: [String.t()],
          definitions: [left_definition()],
          above_to: [left_definition()],
          to: String.t() | nil,
          description: String.t()
        }

  @typedoc "A definition `rollback/2` queues, with its floor."
  @type left_definition :: %{target: String.t(), floor: String.t(), one_to_one: boolean()}

  @doc """
  What `rollback/2` would do, read now; changes nothing. Refuses as
  `rollback/2` does.
  """
  @spec rollback_plan(trellis(), [{:to, String.t()}]) ::
          {:ok, leave_plan()} | {:error, Error.t()}
  def rollback_plan(trellis, opts \\ []) when is_trellis(trellis) and is_list(opts) do
    with {:ok, to} <- rollback_to(opts), do: native(run(trellis, :rollback_plan, [to]))
  end

  @doc """
  Leaves this release for an earlier one, below the catalog floor included
  (`docs/upgrading.md`, "Below the catalog floor"). Run it with the release
  being left, which must own the instance, with its background processes
  stopped. It drops Trellis's schema, the capture triggers and the ledgers
  and empties every target, leaving a restore queue of the definitions and a
  version hold; the earlier release's `migrate/1` restores them and rebuilds
  every target. `to:` names that release, for the plan's `:above_to`.
  Returns what it did. `mix trellis.rollback` asks for confirmation first.
  """
  @spec rollback(trellis(), [{:to, String.t()}]) :: {:ok, leave_plan()} | {:error, Error.t()}
  def rollback(trellis, opts \\ []) when is_trellis(trellis) and is_list(opts) do
    with {:ok, to} <- rollback_to(opts), do: native(run(trellis, :rollback, [to]))
  end

  @doc "Like `rollback/2`, but raises `Trellis.Error`."
  @spec rollback!(trellis(), [{:to, String.t()}]) :: leave_plan()
  def rollback!(trellis, opts \\ []), do: bang(rollback(trellis, opts))

  @doc """
  What `uninstall/1` would do, read now; changes nothing. Refuses as
  `uninstall/1` does.
  """
  @spec uninstall_plan(trellis()) :: {:ok, leave_plan()} | {:error, Error.t()}
  def uninstall_plan(trellis) when is_trellis(trellis),
    do: native(run(trellis, :uninstall_plan, []))

  @doc """
  Removes everything Trellis has in the database: its schema, the capture
  triggers on the source tables, the ledgers and the targets. Run it with
  the release that owns the instance, with every Trellis process stopped.
  Returns what it did. `mix trellis.uninstall` asks for confirmation first.
  """
  @spec uninstall(trellis()) :: {:ok, leave_plan()} | {:error, Error.t()}
  def uninstall(trellis) when is_trellis(trellis), do: native(run(trellis, :uninstall, []))

  @doc "Like `uninstall/1`, but raises `Trellis.Error`."
  @spec uninstall!(trellis()) :: leave_plan()
  def uninstall!(trellis), do: bang(uninstall(trellis))

  defp rollback_to(opts) do
    case Keyword.keys(opts) -- [:to] do
      [] ->
        case Keyword.get(opts, :to) do
          to when is_nil(to) or is_binary(to) -> {:ok, to}
          to -> invalid(":to must be a release version string, got: #{inspect(to)}")
        end

      unknown ->
        invalid("rollback takes only :to, got: #{inspect(unknown)}")
    end
  end

  @doc """
  `pg_dump_output`, the output of a `pg_dump` run with `schema_dump/1`'s
  arguments, without this instance's capture triggers on its source tables,
  which `pg_dump` can't leave out by itself. Reads nothing from the database.
  An `:internal` error when a line still runs one of Trellis's functions
  afterwards: the dump wouldn't load.
  """
  @spec filter_schema_dump(trellis(), String.t()) :: {:ok, String.t()} | {:error, Error.t()}
  def filter_schema_dump(trellis, pg_dump_output)
      when is_trellis(trellis) and is_binary(pg_dump_output) do
    native(
      with {:ok, ref} <- handle_ref(trellis),
           do: Native.filter_schema_dump(ref, pg_dump_output)
    )
  end

  @doc "Like `filter_schema_dump/2`, but raises `Trellis.Error`."
  @spec filter_schema_dump!(trellis(), String.t()) :: String.t()
  def filter_schema_dump!(trellis, pg_dump_output),
    do: bang(filter_schema_dump(trellis, pg_dump_output))

  @doc """
  The SQL that loads this instance's definitions into a database built from
  a schema-only dump that carries the Trellis schema: the format schema
  dumps had before `schema_dump/1`, which still loads. `StructureDump.append/2`
  appends it.

  It holds `INSERT`s for the rows that say what is defined (Trellis's
  migration history, its instance marker, the transform definitions and the catalog rows they need), and nothing else: the ledger,
  the ring, backfill progress, quarantine and claims describe rows a
  schema-only dump doesn't carry. Every definition loads as "defined, not
  built" (`:waiting_to_backfill`), the state a `define/2` commits, including
  one that was paused or quarantined where it was dumped. The rows are one
  repeatable-read snapshot of the database. `migrate/1` on the loaded
  database does nothing.
  """
  @spec dump_definitions_sql(trellis()) :: {:ok, String.t()} | {:error, Error.t()}
  def dump_definitions_sql(trellis) when is_trellis(trellis) do
    native(run(trellis, :dump_definitions_sql, []))
  end

  @doc "Like `dump_definitions_sql/1`, but raises `Trellis.Error`."
  @spec dump_definitions_sql!(trellis()) :: String.t()
  def dump_definitions_sql!(trellis), do: bang(dump_definitions_sql(trellis))

  @doc """
  Rebuilds every definition that reads `source_table` (a bare table name,
  resolved like one in a statement), and returns once that rebuild is
  queued.

  Each `:live` reader reports `:backfilling` (rebuilt by the call itself)
  until the re-read has re-derived every row the table still has and
  deleted any target row it no longer backs. A newly defined transform
  doesn't need this: its backfill is queued for it. Only a table Trellis
  already captures can be re-read; any other is refused.
  """
  @spec request_backfill(trellis(), String.t()) :: :ok | {:error, Error.t()}
  def request_backfill(trellis, source_table)
      when is_trellis(trellis) and is_binary(source_table) do
    unit(run(trellis, :request_backfill, [source_table]))
  end

  @doc "Like `request_backfill/2`, but raises `Trellis.Error`."
  @spec request_backfill!(trellis(), String.t()) :: :ok
  def request_backfill!(trellis, source_table), do: bang(request_backfill(trellis, source_table))

  @doc """
  Every source row the apply path poisoned (gave up on) after `since`,
  oldest first. Poll it with the last entry's `poisoned_at` so a
  whole-table failure doesn't sit unnoticed.
  """
  @spec poisoned_since(trellis(), DateTime.t()) :: {:ok, [PoisonEntry.t()]} | {:error, Error.t()}
  def poisoned_since(trellis, %DateTime{} = since) when is_trellis(trellis) do
    list(
      run(trellis, :poisoned_since, [Trellis.Time.to_micros(since)]),
      &PoisonEntry.from_native/1
    )
  end

  @doc "Like `poisoned_since/2`, but raises `Trellis.Error`."
  @spec poisoned_since!(trellis(), DateTime.t()) :: [PoisonEntry.t()]
  def poisoned_since!(trellis, since), do: bang(poisoned_since(trellis, since))

  @doc """
  Every quarantined transform and paused column, across every transform.
  Cheap enough for a dashboard or health check to poll.
  """
  @spec quarantined(trellis()) :: {:ok, [QuarantineEntry.t()]} | {:error, Error.t()}
  def quarantined(trellis) when is_trellis(trellis) do
    list(run(trellis, :quarantined, []), &QuarantineEntry.from_native/1)
  end

  @doc "Like `quarantined/1`, but raises `Trellis.Error`."
  @spec quarantined!(trellis()) :: [QuarantineEntry.t()]
  def quarantined!(trellis), do: bang(quarantined(trellis))

  @doc """
  The state of one target: a transform (`"order_totals"`) or one of its
  columns (`"order_totals.total"`). A column that isn't paused is `:live`.
  """
  @spec quarantine_status(trellis(), String.t()) ::
          {:ok, QuarantineEntry.t()} | {:error, Error.t()}
  def quarantine_status(trellis, target) when is_trellis(trellis) and is_binary(target) do
    with {:ok, entry} <- native(run(trellis, :quarantine_status, [target])) do
      {:ok, QuarantineEntry.from_native(entry)}
    end
  end

  @doc "Like `quarantine_status/2`, but raises `Trellis.Error`."
  @spec quarantine_status!(trellis(), String.t()) :: QuarantineEntry.t()
  def quarantine_status!(trellis, target), do: bang(quarantine_status(trellis, target))

  @typedoc """
  Options for `sample_quarantined/3`:

  - `:limit`: the most rows to return. Default `100`.
  - `:after`: the `next_cursor` of the previous page. Default `nil`, the
    first page.
  """
  @type sample_option :: {:limit, pos_integer()} | {:after, SamplePage.cursor() | nil}

  @doc """
  One page of the rows quarantined under `target`, to diagnose a
  quarantine's cause: for a column (`"order_totals.total"`), the rows that
  failed evaluating it; for a whole transform (`"order_totals"`), the keys
  poisoned from its source table.

      {:ok, page} = Trellis.sample_quarantined(trellis, "order_totals.total", limit: 50)
      {:ok, next} = Trellis.sample_quarantined(trellis, "order_totals.total", limit: 50, after: page.next_cursor)
  """
  @spec sample_quarantined(trellis(), String.t(), [sample_option()]) ::
          {:ok, SamplePage.t()} | {:error, Error.t()}
  def sample_quarantined(trellis, target, options \\ [])
      when is_trellis(trellis) and is_binary(target) and is_list(options) do
    with {:ok, limit, cursor} <- sample_options(options),
         {:ok, page} <- native(run(trellis, :sample_quarantined, [target, cursor, limit])) do
      {:ok, SamplePage.from_native(page)}
    end
  end

  @doc "Like `sample_quarantined/3`, but raises `Trellis.Error`."
  @spec sample_quarantined!(trellis(), String.t(), [sample_option()]) :: SamplePage.t()
  def sample_quarantined!(trellis, target, options \\ []),
    do: bang(sample_quarantined(trellis, target, options))

  @doc """
  Releases one key `transform` holds in quarantine, once its cause is fixed.
  `source_table` (`"public.orders"` or `"orders"`) and `key` are as
  `sample_quarantined/3` and `poisoned_since/2` report them.

  It stages a recompute of the key, which every transform reading the table
  applies from the key's current row, and discards the changes held for
  `transform` meanwhile. Another transform holding the same key keeps
  holding it. If the cause is still there, the key is poisoned again.
  Resuming the transform releases every key it holds.

  An unknown `transform` is a `:not_found` error, and so is a key it doesn't
  hold, which changes nothing. The release first waits for the drain pages in
  flight on the table to commit; a wait past the lock timeout (30 seconds) is
  a `:timeout` error and changes nothing: call it again.

      :ok = Trellis.release_key(trellis, "order_totals", "public.orders", "42")
  """
  @spec release_key(trellis(), String.t(), String.t(), String.t()) :: :ok | {:error, Error.t()}
  def release_key(trellis, transform, source_table, key)
      when is_trellis(trellis) and is_binary(transform) and is_binary(source_table) and
             is_binary(key) do
    unit(run(trellis, :release_key, [transform, source_table, key]))
  end

  @doc "Like `release_key/4`, but raises `Trellis.Error`."
  @spec release_key!(trellis(), String.t(), String.t(), String.t()) :: :ok
  def release_key!(trellis, transform, source_table, key),
    do: bang(release_key(trellis, transform, source_table, key))

  @doc """
  Whether at least one drain worker is alive anywhere in the fleet. With
  none, nothing reaches a target table: poll this from a health check.
  """
  @spec has_live_drain_workers(trellis()) :: {:ok, boolean()} | {:error, Error.t()}
  def has_live_drain_workers(trellis) when is_trellis(trellis),
    do: native(run(trellis, :has_live_drain_workers, []))

  @doc "Like `has_live_drain_workers/1`, but raises `Trellis.Error`."
  @spec has_live_drain_workers!(trellis()) :: boolean()
  def has_live_drain_workers!(trellis), do: bang(has_live_drain_workers(trellis))

  @doc """
  Whether the staging worker (which installs change capture and starts
  backfills) is alive anywhere in the fleet. The other half of the health check.
  """
  @spec has_live_staging_worker(trellis()) :: {:ok, boolean()} | {:error, Error.t()}
  def has_live_staging_worker(trellis) when is_trellis(trellis),
    do: native(run(trellis, :has_live_staging_worker, []))

  @doc "Like `has_live_staging_worker/1`, but raises `Trellis.Error`."
  @spec has_live_staging_worker!(trellis()) :: boolean()
  def has_live_staging_worker!(trellis), do: bang(has_live_staging_worker(trellis))

  @doc """
  Pauses, now, the definitions that read a table whose Trellis capture was
  changed outside Trellis (a trigger disabled, dropped or recreated, a
  capture function replaced, the table gone), and returns the qualified
  names of those tables.

  The staging worker's reconcile pass does the same on its own cadence, with
  a `Trellis.CaptureFailure` of kind `:disruption` on each paused
  definition's status. This is for a caller that has just done something
  that disrupts capture, like a fixture load, and needs the readers paused
  before it goes on. It installs, repairs and rebuilds nothing, and resuming
  is still the caller's (`Trellis.TestSupport` does it for a test suite).
  Safe beside a running staging worker.
  """
  @spec detect_capture_disruptions(trellis()) :: {:ok, [String.t()]} | {:error, Error.t()}
  def detect_capture_disruptions(trellis) when is_trellis(trellis),
    do: native(run(trellis, :detect_capture_disruptions, []))

  @doc "Like `detect_capture_disruptions/1`, but raises `Trellis.Error`."
  @spec detect_capture_disruptions!(trellis()) :: [String.t()]
  def detect_capture_disruptions!(trellis), do: bang(detect_capture_disruptions(trellis))

  @typedoc "An opaque `watermark_token/1` token."
  @opaque watermark :: String.t()

  @doc """
  A read-your-writes token covering every write committed before this call.
  Take it after a source-table write commits, then pass it to
  `await_converged/3` to wait for that write to reach its targets.
  """
  @spec watermark_token(trellis()) :: {:ok, watermark()} | {:error, Error.t()}
  def watermark_token(trellis) when is_trellis(trellis),
    do: native(run(trellis, :watermark_token, []))

  @doc "Like `watermark_token/1`, but raises `Trellis.Error`."
  @spec watermark_token!(trellis()) :: watermark()
  def watermark_token!(trellis), do: bang(watermark_token(trellis))

  @doc """
  Waits until every change committed at or before `token` has reached its
  target tables, or `timeout_ms` passes (a `:timeout` error; retry it).

  It waits for captured changes only. When this returns, a transform that
  isn't `:live` yet may still be missing rows (see `status/2`), and so may
  one whose source just had DDL or a `TRUNCATE`, until the next reconcile
  pass (`docs/embedding.md`, "Reading your own writes").

  A call returns within 30 seconds, so a longer `timeout_ms` is cut short
  with a `:timeout` error: to wait longer, call again. The wait holds no
  scheduler, and other calls on the handle run beside it.
  """
  @spec await_converged(trellis(), watermark(), non_neg_integer()) :: :ok | {:error, Error.t()}
  def await_converged(trellis, token, timeout_ms)
      when is_trellis(trellis) and is_binary(token) and is_integer(timeout_ms) do
    if timeout_ms in 0..@max_timeout_ms do
      unit(run(trellis, :await_converged, [token, timeout_ms]))
    else
      invalid(":timeout_ms must be a non-negative integer, got: #{inspect(timeout_ms)}")
    end
  end

  @doc "Like `await_converged/3`, but raises `Trellis.Error`."
  @spec await_converged!(trellis(), watermark(), non_neg_integer()) :: :ok
  def await_converged!(trellis, token, timeout_ms),
    do: bang(await_converged(trellis, token, timeout_ms))

  @typedoc """
  Options for `self_check/3`:

  - `:timeout_ms` (required): how long a page of the job waits for the
    target to catch up, per wait. A `:standard` check waits up to twice per
    page, a `:strict` one once.
  - `:mode`: `:standard` (default) re-checks anything that differs after a
    fresh wait, so a change still in flight isn't reported; it is safe while
    the source is being written. `:strict` skips the re-check, and is only
    sound once writes to the audited tables have stopped.
  """
  @type self_check_option ::
          {:timeout_ms, non_neg_integer()}
          | {:mode, :standard | :strict}

  @doc """
  Starts a background check of `target_table` against a fresh recompute of
  its definition from the source tables, and returns the `Trellis.SelfCheckJob`
  at once. See `t:self_check_option/0`.

  The comparison is a drain worker's, a page of keys at a time (with no
  drain worker anywhere in the fleet the job stays `:queued`, as a define
  does). Poll `self_check_job/2` with the job's `id` until it is finished
  (`Trellis.SelfCheckJob.finished?/1`); its `Trellis.SelfCheckReport` is then
  the verdict:

      {:ok, job} = Trellis.self_check(trellis, "order_totals", timeout_ms: 30_000)
      {:ok, %Trellis.SelfCheckJob{state: :done, report: report}} = Trellis.self_check_job(trellis, job.id)

  A target whose job is still `:queued` or `:running` gets that job back,
  whatever options this call passed; a finished job stays until the next
  `self_check/3` of its target replaces it. Only a one-row-per-source-key
  transform can be audited; an aggregate target is a `:validation` error,
  and an unknown one
  `:not_found`. A column that is paused is left out of the comparison.

  The call reads nothing of the target, so it returns well inside the
  30-second call limit.
  """
  @spec self_check(trellis(), String.t(), [self_check_option()]) ::
          {:ok, SelfCheckJob.t()} | {:error, Error.t()}
  def self_check(trellis, target_table, options)
      when is_trellis(trellis) and is_binary(target_table) and is_list(options) do
    with {:ok, opts} <- self_check_options(options),
         {:ok, job} <-
           native(
             run(trellis, :self_check, [
               target_table,
               Atom.to_string(opts.mode),
               opts.timeout_ms
             ])
           ) do
      {:ok, SelfCheckJob.from_native(job)}
    end
  end

  @doc "Like `self_check/3`, but raises `Trellis.Error`."
  @spec self_check!(trellis(), String.t(), [self_check_option()]) :: SelfCheckJob.t()
  def self_check!(trellis, target_table, options),
    do: bang(self_check(trellis, target_table, options))

  @doc """
  The `Trellis.SelfCheckJob` that `self_check/3` returned with this `id`, as
  it stands now: its state, how many keys it has compared so far, and, once
  it is `:done`, its report. `nil` when there is none: a newer `self_check/3`
  of its target replaced it, or its transform was dropped.
  """
  @spec self_check_job(trellis(), integer()) ::
          {:ok, SelfCheckJob.t() | nil} | {:error, Error.t()}
  def self_check_job(trellis, id) when is_trellis(trellis) and is_integer(id) do
    if id in @min_job_id..@max_limit//1 do
      with {:ok, job} <- native(run(trellis, :self_check_job, [id])) do
        {:ok, job && SelfCheckJob.from_native(job)}
      end
    else
      invalid("the job id is out of range, got: #{inspect(id)}")
    end
  end

  @doc "Like `self_check_job/2`, but raises `Trellis.Error`."
  @spec self_check_job!(trellis(), integer()) :: SelfCheckJob.t() | nil
  def self_check_job!(trellis, id), do: bang(self_check_job(trellis, id))

  @doc """
  Stops the handle's background work and waits for its threads to exit. Calls
  still in flight are cancelled, not waited for: their callers get a
  `:validation` error, like any later call on the handle. Shutting down again
  is `:ok`.
  """
  @spec shutdown(trellis()) :: :ok | {:error, Error.t()}
  def shutdown(%__MODULE__{ref: ref}), do: unit(Native.shutdown(ref))

  def shutdown(server) when is_trellis(server) do
    invalid(
      "#{inspect(server)} is a supervised Trellis, which its supervisor shuts down; " <>
        "stop it with Supervisor.terminate_child/2, not shutdown/1"
    )
  end

  @doc "Like `shutdown/1`, but raises `Trellis.Error`."
  @spec shutdown!(trellis()) :: :ok
  def shutdown!(trellis), do: bang(shutdown(trellis))

  defp validate_options(options) do
    with :ok <- check_keys(options),
         {:ok, url} <- fetch_url(options) do
      options = Map.merge(@defaults, Map.put(options, :url, url))

      cond do
        not is_binary(options.schema) ->
          invalid(":schema must be a string, got: #{inspect(options.schema)}")

        not is_binary(options.target_schema) ->
          invalid(":target_schema must be a string, got: #{inspect(options.target_schema)}")

        not is_boolean(options.staging) ->
          invalid(":staging must be a boolean, got: #{inspect(options.staging)}")

        not (is_integer(options.drain_threads) and options.drain_threads >= 0) ->
          invalid(
            ":drain_threads must be a non-negative integer, got: #{inspect(options.drain_threads)}"
          )

        not (is_integer(options.worker_threads) and options.worker_threads >= 1) ->
          invalid(
            ":worker_threads must be a positive integer, got: #{inspect(options.worker_threads)}"
          )

        not (is_integer(options.max_call_pool_size) and options.max_call_pool_size >= 1) ->
          invalid(
            ":max_call_pool_size must be a positive integer, got: " <>
              inspect(options.max_call_pool_size)
          )

        not (is_integer(options.call_pool_wait_timeout_ms) and
                 options.call_pool_wait_timeout_ms in 0..@max_timeout_ms) ->
          invalid(
            ":call_pool_wait_timeout_ms must be a non-negative integer, got: " <>
              inspect(options.call_pool_wait_timeout_ms)
          )

        not (is_integer(options.claim_grace_period_ms) and
                 options.claim_grace_period_ms in 0..@max_timeout_ms) ->
          invalid(
            ":claim_grace_period_ms must be a non-negative integer, got: " <>
              inspect(options.claim_grace_period_ms)
          )

        not (is_integer(options.ring_warn_bytes) and
                 options.ring_warn_bytes in 0..@max_timeout_ms) ->
          invalid(
            ":ring_warn_bytes must be a non-negative integer, got: " <>
              inspect(options.ring_warn_bytes)
          )

        true ->
          {:ok, options}
      end
    end
  end

  defp check_keys(options) do
    known = [:url | Map.keys(@defaults)]

    case Map.keys(options) -- known do
      [] -> :ok
      unknown -> invalid("unknown options #{inspect(unknown)}; known: #{inspect(known)}")
    end
  end

  defp fetch_url(options) do
    case Map.fetch(options, :url) do
      {:ok, url} when is_binary(url) and url != "" -> {:ok, url}
      {:ok, url} -> invalid(":url must be a non-empty string, got: #{inspect(url)}")
      :error -> invalid(":url is required")
    end
  end

  defp sample_options(options) do
    case Keyword.split(options, [:limit, :after]) do
      {_, [_ | _] = unknown} ->
        invalid("unknown options #{inspect(Keyword.keys(unknown))}; known: [:limit, :after]")

      {known, []} ->
        limit = Keyword.get(known, :limit, 100)
        cursor = Keyword.get(known, :after)

        cond do
          not (is_integer(limit) and limit in 1..@max_limit) ->
            invalid(":limit must be a positive integer, got: #{inspect(limit)}")

          not (is_nil(cursor) or is_binary(cursor)) ->
            invalid(":after must be a cursor from a previous page, got: #{inspect(cursor)}")

          true ->
            {:ok, limit, cursor}
        end
    end
  end

  @self_check_keys [:timeout_ms, :mode]

  defp self_check_options(options) do
    case Keyword.split(options, @self_check_keys) do
      {_, [_ | _] = unknown} ->
        invalid(
          "unknown options #{inspect(Keyword.keys(unknown))}; known: #{inspect(@self_check_keys)}"
        )

      {known, []} ->
        opts = Map.merge(%{mode: :standard}, Map.new(known))
        timeout_ms = Map.get(opts, :timeout_ms)

        cond do
          not (is_integer(timeout_ms) and timeout_ms in 0..@max_timeout_ms) ->
            invalid(
              ":timeout_ms is required and must be a non-negative integer, got: #{inspect(timeout_ms)}"
            )

          opts.mode not in [:standard, :strict] ->
            invalid(":mode must be :standard or :strict, got: #{inspect(opts.mode)}")

          true ->
            {:ok, opts}
        end
    end
  end

  defp invalid(message), do: {:error, Error.validation(message)}

  # A native call on a handle, or on the handle a supervised Trellis owns,
  # run in the calling process: it submits the call and waits for the reply
  # (`Native.call/3`).
  defp run(trellis, function, args) do
    with {:ok, ref} <- handle_ref(trellis), do: Native.call(ref, function, args)
  end

  # The handle's NIF resource, which only the node that connected it can use:
  # on another node it is a plain reference, which the NIF would refuse as a
  # bad argument.
  defp handle_ref(%__MODULE__{ref: ref}), do: local_ref(ref)
  defp handle_ref(server), do: local_ref(Trellis.Owner.handle_ref(server))

  defp local_ref(ref) when node(ref) == node(), do: {:ok, ref}

  defp local_ref(ref) do
    {:error,
     {"validation", nil,
      "this Trellis handle was connected on node #{node(ref)}; " <>
        "a handle works only on the node that connected it, so call it there"}}
  end

  defp list(reply, from_native) do
    with {:ok, items} <- native(reply) do
      {:ok, Enum.map(items, from_native)}
    end
  end

  defp native({:ok, value}), do: {:ok, value}
  defp native({:error, error}), do: {:error, Error.from_native(error)}

  defp unit(reply) do
    case native(reply) do
      {:ok, :ok} -> :ok
      {:error, _} = error -> error
    end
  end

  defp bang(:ok), do: :ok
  defp bang({:ok, value}), do: value
  defp bang({:error, %Error{} = error}), do: raise(error)
end
