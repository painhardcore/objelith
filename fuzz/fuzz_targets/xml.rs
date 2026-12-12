#![no_main]

libfuzzer_sys::fuzz_target!(|data: &[u8]| {
    objelith::fuzzing::xml(data, None);
});
