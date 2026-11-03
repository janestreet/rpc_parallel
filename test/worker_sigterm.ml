open Core
open Async

(* Spawns a daemonized worker, sends it SIGTERM, and waits for it to die. The worker
   records what ran during its shutdown in [DIR/events]. *)

module Worker = struct
  module T = struct
    type 'worker functions = unit

    module Worker_state = struct
      type init_arg = string [@@deriving bin_io]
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

      let init_worker_state dir =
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
        Writer.save (Filename.concat dir "pid") ~contents:(Pid.to_string (Unix.getpid ()))
      ;;

      let init_connection_state ~connection:_ ~worker_state:() () = return ()
    end
  end

  include Rpc_parallel.Make (T)
end

let main ~dir =
  let%bind worker =
    Worker.spawn_exn
      ~on_failure:Error.raise
      ~shutdown_on:Heartbeater_connection_timeout
      ~redirect_stdout:`Dev_null
      ~redirect_stderr:`Dev_null
      dir
  in
  let%bind connection = Worker.Connection.client_exn worker () in
  let%bind pid = Reader.file_contents (Filename.concat dir "pid") in
  let pid = Pid.of_string (String.strip pid) in
  Signal_unix.send_exn Signal.term (`Pid pid);
  match%map
    Clock_ns.with_timeout
      (Time_ns.Span.of_sec 10.)
      (Worker.Connection.close_finished connection)
  with
  | `Result () -> ()
  | `Timeout -> failwith "Worker did not exit after SIGTERM"
;;

let command =
  Command.async
    ~summary:"Test worker shutdown on SIGTERM"
    (let%map_open.Command dir = anon ("DIR" %: string) in
     fun () -> main ~dir)
;;

let () = Rpc_parallel_krb_public.start_app ~krb_mode:For_unit_test command
