//! The examples of the repository that run, each as its README runs it.
//!
//! A test opens an [`Example`](gaslightmq_test_clients::Example) on the directory of its example, and runs the lines
//! of the README as they are written: `gmq` from the image of GaslightMQ, and `kcat` and `curl` next to it, on a
//! machine of its own, so each example has the ports that its files name. A line that the README does not hold fails
//! the test, and so does a line of the README that the test did not run, so the README and its test say the same.
//! Example 11 hands its reader a Compose file and a CI file, and no line for a client: its tests run those files.
//!
//! The tests need Docker and the image of GaslightMQ: `just test-clients` builds it, and names it in
//! `GASLIGHTMQ_IMAGE`. What a README promises and no line of it shows, a test reads from the control plane of
//! `gmq`, as the reader would in the UI.
//!
//! Example 09 waits for TLS and SASL, and so does the proxy in front of a real cluster of example 11.

mod avro_and_schema_registry;
mod broker_node_goes_down;
mod complete_orders_setup;
mod delays_for_one_client;
mod errors_on_a_topic;
mod fixed_records;
mod live_traffic;
mod scenario_step_by_step;
mod several_environments;
mod virtual_records;
