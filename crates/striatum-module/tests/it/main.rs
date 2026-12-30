mod both_modules_e2e;
mod causes_tests;
mod clean_shutdown;
mod connection_file;
mod doctor_tests;
mod help_tests;
mod managed_settings;
mod module_page_tests;
#[cfg(unix)]
mod pipe_output_tests;
mod real_daemon_e2e;
#[path = "../support/real_programs_tests.rs"]
mod real_programs;
mod registration_channel;
mod resident_memory_tests;
mod routing_child_tests;
mod routing_config_startup;
mod slow_start_tests;
mod store_template_tests;
#[cfg(windows)]
mod windows_program_info_tests;
