mod commands;
mod registry;
mod state;

use state::AppState;
use tauri::Manager;

#[cfg_attr(mobile, tauri::mobile_entry_point)]
pub fn run() {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "streamhive=info".into()),
        )
        .init();

    tauri::Builder::default()
        .setup(|app| {
            let workspace_dir = app
                .path()
                .app_data_dir()
                .unwrap_or_else(|_| std::env::temp_dir().join("streamhive"))
                .join("workspace");
            let state = AppState::new(workspace_dir)?;
            app.manage(state);
            if let Some(window) = app.get_webview_window("main") {
                let _ = window.set_icon(tauri::include_image!("icons/icon.png"));
            }
            Ok(())
        })
        .on_window_event(|window, event| {
            if let tauri::WindowEvent::Destroyed = event {
                if let Some(state) = window.try_state::<AppState>() {
                    state.cancel_all_tails();
                }
            }
        })
        .invoke_handler(tauri::generate_handler![
            commands::get_workspace_path,
            commands::list_connector_types,
            commands::list_connections,
            commands::load_connection,
            commands::save_connection,
            commands::delete_connection,
            commands::duplicate_connection,
            commands::test_connection,
            commands::connect_connection,
            commands::disconnect_connection,
            commands::list_resources,
            commands::describe_resource,
            commands::create_resource,
            commands::update_resource,
            commands::delete_resource,
            commands::purge_resource,
            commands::delete_message,
            commands::browse_messages,
            commands::publish_message,
            commands::start_tail,
            commands::stop_tail,
            commands::list_failure_stores,
            commands::list_failed_items,
            commands::retry_failed_items,
            commands::get_overview,
            commands::list_consumer_groups,
            commands::describe_consumer_group,
            commands::delete_consumer_group,
            commands::reset_consumer_group_offsets,
            commands::describe_broker,
            commands::update_broker_config,
            commands::get_topology,
            commands::list_fixtures,
            commands::capture_fixture,
            commands::verify_fixture,
            commands::export_fixture_ndjson,
            commands::delete_fixture,
            commands::replay_fixture,
            commands::list_schemas,
            commands::describe_schema,
            commands::register_schema,
            commands::delete_schema,
            commands::get_schema_by_id,
        ])
        .run(tauri::generate_context!())
        .expect("error while running StreamHive");
}
