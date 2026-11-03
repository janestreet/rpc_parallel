open Core
open Async

module Worker = struct
  module T = struct
    type 'worker functions = unit

    module Worker_state = struct
      type init_arg =
        { dir : string
        ; hang_at_shutdown : bool
        }
      [@@deriving bin_io]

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

      let init_worker_state { Worker_state.dir; hang_at_shutdown } =
        let events = Filename.concat dir "events" in
        let append_event event =
          Writer.with_file events ~append:true ~f:(fun writer ->
            Writer.write_line writer event;
            return ())
        in
        if hang_at_shutdown
        then
          Shutdown.set_default_force (fun () -> Clock_ns.after (Time_ns.Span.of_sec 1.));
        Stdlib.at_exit (fun () ->
          Out_channel.with_file events ~append:true ~f:(fun out_channel ->
            Out_channel.output_string
              out_channel
              [%string
                "exit-status: %{Sexp.to_string_hum ([%sexp_of: Shutdown.Maybe_status.t] \
                 (Shutdown.shutting_down ()))}\n"]));
        Shutdown.at_shutdown (fun () ->
          let%bind () = append_event "shutdown-started" in
          if hang_at_shutdown
          then Deferred.never ()
          else (
            let%bind () = Clock_ns.after (Time_ns.Span.of_int_ms 100) in
            append_event "shutdown-finished"));
        return ()
      ;;

      let init_connection_state ~connection:_ ~worker_state:() () = return ()
    end
  end

  include Rpc_parallel.Make (T)
end

let main ~dir ~hang_at_shutdown =
  let%map (_worker : Worker.t) =
    Worker.spawn_exn
      ~on_failure:Error.raise
      ~shutdown_on:Heartbeater_connection_timeout
      ~redirect_stdout:`Dev_null
      ~redirect_stderr:`Dev_null
      { dir; hang_at_shutdown }
  in
  ()
;;

let command =
  Command.async
    ~summary:"Test opt-in worker shutdown during master shutdown"
    (let%map_open.Command hang_at_shutdown = flag "-hang-at-shutdown" no_arg ~doc:""
     and dir = anon ("DIR" %: string) in
     fun () -> main ~dir ~hang_at_shutdown)
;;

let () =
  Rpc_parallel_krb_public.start_app
    ~krb_mode:For_unit_test
    ~propagate_shutdown_to_workers:(Time_ns.Span.of_int_ms 500)
    command
;;
