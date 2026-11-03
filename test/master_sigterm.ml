open Core
open Async

(* Sends itself SIGTERM and waits to die, optionally after spawning a worker so that this
   master process has started its Rpc server. The master records what ran during its
   shutdown in [DIR/events]. *)

module Worker = struct
  module T = struct
    type 'worker functions = unit

    module Worker_state = struct
      type init_arg = unit [@@deriving bin_io]
      type t = unit
    end

    module Connection_state = struct
      type init_arg = unit [@@deriving bin_io]
      type t = unit
    end

    module Functions
        (_ : Rpc_parallel.Creator
             with type worker_state := Worker_state.t
              and type connection_state := Connection_state.t) =
    struct
      let functions = ()
      let init_worker_state () = return ()
      let init_connection_state ~connection:_ ~worker_state:() () = return ()
    end
  end

  include Rpc_parallel.Make (T)
end

let main ~dir ~should_spawn_worker =
  let events = Filename.concat dir "events" in
  let append_event event =
    Writer.with_file events ~append:true ~f:(fun writer ->
      Writer.write_line writer event;
      return ())
  in
  Stdlib.at_exit (fun () ->
    Out_channel.with_file events ~append:true ~f:(fun out_channel ->
      Out_channel.output_string
        out_channel
        [%string
          "exit-status: %{Sexp.to_string_hum ([%sexp_of: Shutdown.Maybe_status.t] \
           (Shutdown.shutting_down ()))}\n"]));
  Shutdown.at_shutdown (fun () ->
    let%bind () = append_event "shutdown-started" in
    let%bind () = Clock_ns.after (Time_ns.Span.of_int_ms 100) in
    append_event "shutdown-finished");
  let%bind () =
    if should_spawn_worker
    then (
      let%map (_ : Worker.t) =
        Worker.spawn_exn
          ~on_failure:Error.raise
          ~shutdown_on:Heartbeater_connection_timeout
          ~redirect_stdout:`Dev_null
          ~redirect_stderr:`Dev_null
          ()
      in
      ())
    else return ()
  in
  Signal_unix.send_exn Signal.term (`Pid (Unix.getpid ()));
  let%map () = Clock_ns.after (Time_ns.Span.of_sec 10.) in
  failwith "Master did not exit after SIGTERM"
;;

let command =
  Command.async
    ~summary:"Test master shutdown on SIGTERM"
    (let%map_open.Command should_spawn_worker =
       flag
         "-spawn-worker"
         no_arg
         ~doc:" spawn a worker (starting this master's Rpc server) before sending SIGTERM"
     and dir = anon ("DIR" %: string) in
     fun () -> main ~dir ~should_spawn_worker)
;;

let () = Rpc_parallel_krb_public.start_app ~krb_mode:For_unit_test command
