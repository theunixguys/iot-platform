# ESP32-S3 / LD2410C

Reference board ESP32-S3 N16R8, Arduino ESP32 core 3.3.13, Nick Reynolds ld2410 library (install separately). Open radarv050/radarv050.ino. Copy secrets.example.h to secrets.h in the sketch directory and edit Wi-Fi, collector URL, ID and API key. Example addresses are documentation-only. DHCP is enabled. OTA is disabled by default.

Wire radar VCC to 5V, GND to GND, radar TX to GPIO18 (ESP RX), radar RX to GPIO17 (ESP TX). OUT unused. UART 256000 baud. Select ESP32S3 Dev Module, 16 MB flash, OPI PSRAM and an OTA-capable partition scheme; native USB CDC enabled. Verify board-specific pinout and settings. Configure zone distance and energy in ZoneConfig; persisted NVS settings can override compiled defaults. Default maximum is 305 cm, while the dashboard reference is 450 cm; align them to your installation. Erasing flash removes persisted settings. Confirm startup configuration and telemetry before relying on alerts.
