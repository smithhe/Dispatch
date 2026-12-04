#![cfg_attr(not(debug_assertions), windows_subsystem = "windows")]

fn main() {
    dispatch_desktop_lib::run();
}
