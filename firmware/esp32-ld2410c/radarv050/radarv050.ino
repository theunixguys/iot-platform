// ESP32-S3 N16R8 / LD2410C / outbound HTTP firmware v0.5.0
// Configure credentials and ZoneConfig defaults before flashing.

#include <WiFi.h>
#include "secrets.h"
#include <Preferences.h>
#include <ld2410.h>
#include <HTTPClient.h>
#include <ArduinoOTA.h>
#include <esp_system.h>
#include <esp_timer.h>
#include <freertos/FreeRTOS.h>
#include <freertos/task.h>

// ====================================
// Network configuration
// ====================================

const char* hostname = "esp32-presence";
const char* firmwareVersion = "0.5.0";

IPAddress local_IP(192, 0, 2, 20);
IPAddress gateway(192, 0, 2, 1);
IPAddress subnet(255, 255, 255, 0);
IPAddress primaryDNS(192, 0, 2, 1);
IPAddress secondaryDNS(8, 8, 8, 8);

#define RADAR_RX 18
#define RADAR_TX 17

ld2410 radar;
Preferences preferences;

// Set false to retain the original static address.
constexpr bool useDHCP = true;
uint32_t lastReconnect = 0;
#include <atomic>
std::atomic<bool> transportSeen{false};
std::atomic<uint32_t> lastTransportOK{0}, reconnects{0}, wifiRestarts{0}, disconnects{0}, disconnectReason{0};
uint32_t watchdogReboots = 0;
bool rebootUsed = false;
uint8_t recoveryStage = 0;
Preferences recoveryPrefs;
bool recoveryStorageOK = false;


// Set these before flashing. Use a separate strong OTA password.
constexpr bool enableOTA = false; // Temporary inbound maintenance option

// ====================================
// Zone configuration
// ====================================

struct ZoneConfig {
    uint16_t minDistanceCm = 0;
    uint16_t maxDistanceCm = 305;
    uint8_t minMovingEnergy = 30;
    uint8_t minStationaryEnergy = 30;
    uint32_t enterDelayMs = 1000;
    uint32_t exitDelayMs = 5000;
};

ZoneConfig zoneConfig;
ZoneConfig savedConfig;

bool configPersisted = false;

// ====================================
// Zone state
// ====================================

bool zonePresence = false;
bool zoneCandidate = false;
bool zoneValid = false;
// Raw validity is immediate; operational health is debounced.
constexpr uint32_t HEALTH_FAIL_MS = 3000, HEALTH_RECOVER_MS = 2000;
bool sensorHealthy = false, healthKnown = false;
bool healthCandidate = false, healthCandidateSet = false;
uint32_t healthCandidateSince = 0, maxRadarLoopUs = 0;
void updateSensorHealth(bool connected, uint32_t now) {
    if (!healthCandidateSet || connected != healthCandidate) {
        healthCandidateSet = true;
        healthCandidate = connected;
        healthCandidateSince = now;
    }
    if ((!healthKnown || sensorHealthy != connected) &&
        now - healthCandidateSince >= (connected ? HEALTH_RECOVER_MS : HEALTH_FAIL_MS)) {
        sensorHealthy = connected;
        healthKnown = true;
    }
}
bool transitionPending = false;

uint32_t transitionStarted = 0;
uint32_t presenceStarted = 0;
uint32_t presenceEventCount = 0;

// ====================================
// Configuration validation
// ====================================

bool validConfig(const ZoneConfig& c) {
    return c.minDistanceCm < c.maxDistanceCm &&
           c.maxDistanceCm <= 600 &&
           c.minMovingEnergy <= 100 &&
           c.minStationaryEnergy <= 100 &&
           c.enterDelayMs <= 30000 &&
           c.exitDelayMs <= 60000;
}

bool configsEqual(const ZoneConfig& a,
                  const ZoneConfig& b) {
    return a.minDistanceCm == b.minDistanceCm &&
           a.maxDistanceCm == b.maxDistanceCm &&
           a.minMovingEnergy == b.minMovingEnergy &&
           a.minStationaryEnergy == b.minStationaryEnergy &&
           a.enterDelayMs == b.enterDelayMs &&
           a.exitDelayMs == b.exitDelayMs;
}

// ====================================
// Persistent configuration
// ====================================

void loadConfig() {
    if (!preferences.begin("radar", true)) {
        Serial.println("Using default configuration");
        return;
    }

    ZoneConfig c;

    if (preferences.getBytesLength("config-v1") ==
        sizeof(ZoneConfig)) {

        size_t bytes = preferences.getBytes(
            "config-v1", &c, sizeof(c)
        );

        if (bytes == sizeof(c) && validConfig(c)) {
            zoneConfig = c;
            savedConfig = c;
            configPersisted = true;
            Serial.println("Configuration loaded from NVS");
        }
    }

    preferences.end();
}

bool saveConfig() {

    if (configPersisted &&
        configsEqual(zoneConfig, savedConfig)) {
        return true;
    }

    if (!preferences.begin("radar", false)) {
        return false;
    }

    size_t bytes = preferences.putBytes(
        "config-v1",
        &zoneConfig,
        sizeof(zoneConfig)
    );

    preferences.end();

    if (bytes != sizeof(zoneConfig)) {
        return false;
    }

    savedConfig = zoneConfig;
    configPersisted = true;

    Serial.println("Configuration saved to NVS");
    return true;
}

void applyConfig(const ZoneConfig& c) {
    zoneConfig = c;
    transitionPending = false;
    Serial.println("Configuration applied");
}

// ====================================
// Zone detection
// ====================================

bool targetInZone(uint16_t distance,
                  uint8_t energy,
                  uint8_t minEnergy) {

    return distance > 0 &&
           distance >= zoneConfig.minDistanceCm &&
           distance <= zoneConfig.maxDistanceCm &&
           energy >= minEnergy;
}

void updateZonePresence() {

    uint32_t now = millis();

    bool connected = radar.isConnected();
    updateSensorHealth(connected, now);
    if (!connected) {
        zoneValid = false;
        zoneCandidate = false;
        transitionPending = false;
        return;
    }

    zoneValid = true;

    bool movingInZone =
        radar.movingTargetDetected() &&
        targetInZone(
            radar.movingTargetDistance(),
            radar.movingTargetEnergy(),
            zoneConfig.minMovingEnergy
        );

    bool stationaryInZone =
        radar.stationaryTargetDetected() &&
        targetInZone(
            radar.stationaryTargetDistance(),
            radar.stationaryTargetEnergy(),
            zoneConfig.minStationaryEnergy
        );

    zoneCandidate = movingInZone || stationaryInZone;

    if (zoneCandidate == zonePresence) {
        transitionPending = false;
        return;
    }

    if (!transitionPending) {
        transitionPending = true;
        transitionStarted = now;
    }

    uint32_t requiredDelay = zoneCandidate
        ? zoneConfig.enterDelayMs
        : zoneConfig.exitDelayMs;

    if (now - transitionStarted < requiredDelay) {
        return;
    }

    zonePresence = zoneCandidate;
    transitionPending = false;

    if (zonePresence) {
        presenceStarted = now;
        presenceEventCount++;

        Serial.printf(
            "ZONE OCCUPIED - Event #%lu\n",
            (unsigned long)presenceEventCount
        );
    } else {
        Serial.println("ZONE CLEAR");
    }
}

// Telemetry snapshots: only the Arduino loop accesses the radar.
struct Snapshot {
    bool valid, occupied, raw, moving, stationary, healthy, healthKnown;
    unsigned md, sd, me, se;
    uint32_t events, duration, uptime, heap, loopMaxUs;
    int rssi;
};
struct Delivery { Snapshot sample; uint32_t sequence; };
constexpr unsigned QUEUE_SIZE = 64;
portMUX_TYPE telemetryMux = portMUX_INITIALIZER_UNLOCKED;
Snapshot latest{};
Delivery pending[QUEUE_SIZE];
unsigned head = 0, count = 0;
uint32_t sequence = 0, dropped = 0, sent = 0, failures = 0;
int lastHTTP = 0;
uint32_t lastHTTPMs = 0, maxHTTPMs = 0;
bool snapshotReady = false;
char bootID[33];

void captureTelemetry() {
    Snapshot n{};
    n.valid = zoneValid && radar.isConnected();
    n.healthy = sensorHealthy;
    n.healthKnown = healthKnown;
    n.loopMaxUs = maxRadarLoopUs;
    n.occupied = n.valid && zonePresence;
    n.raw = n.valid && radar.presenceDetected();
    n.moving = n.valid && radar.movingTargetDetected();
    n.stationary = n.valid && radar.stationaryTargetDetected();
    if (n.moving) { n.md = radar.movingTargetDistance(); n.me = radar.movingTargetEnergy(); }
    if (n.stationary) { n.sd = radar.stationaryTargetDistance(); n.se = radar.stationaryTargetEnergy(); }
    n.events = presenceEventCount;
    n.duration = n.occupied ? (millis()-presenceStarted)/1000UL : 0;
    n.uptime = esp_timer_get_time()/1000000ULL;
    n.heap = ESP.getFreeHeap();
    n.rssi = WiFi.RSSI();
    portENTER_CRITICAL(&telemetryMux);
    static bool haveValidPresence = false, lastValidPresence = false;
    bool changed = !snapshotReady || n.healthKnown != latest.healthKnown ||
                   n.healthy != latest.healthy;
    if (n.valid) {
        changed |= !haveValidPresence || n.occupied != lastValidPresence;
        haveValidPresence = true;
        lastValidPresence = n.occupied;
    }
    latest = n;
    snapshotReady = true;
    if (changed) {
        if (count == QUEUE_SIZE) { ++dropped; }
        else { pending[(head+count)%QUEUE_SIZE] = {n, ++sequence}; ++count; }
    }
    portEXIT_CRITICAL(&telemetryMux);
}

void recoverNetwork() {
    // Recovery runs in the telemetry task, away from radar sampling.
    // One reboot per transport outage, persisted across reboot.
    uint32_t age = millis() - lastTransportOK.load();
    if (strcmp(apiKey,"REPLACE_WITH_COLLECTOR_API_KEY")) {
        if (age < 60000) {
            recoveryStage = 0;
            if (rebootUsed && transportSeen.load() && age < 5000 && millis() > 60000 && recoveryStorageOK) {
                if (recoveryPrefs.putBool("used", false)) rebootUsed = false;
            }
        } else if (age >= 300000 && !rebootUsed && recoveryStorageOK) {
            if (recoveryPrefs.putBool("used", true)) {
                recoveryPrefs.putUInt("reboots", watchdogReboots + 1);
                Serial.println("Network watchdog: reboot (RAM queue will be lost)");
                ESP.restart();
            }
        } else if (age >= 120000 && (recoveryStage < 2 || millis()-lastReconnect >= 120000)) {
            recoveryStage = 2;
            lastReconnect = millis();
            ++wifiRestarts;
            Serial.println("Network watchdog: restart station");
            WiFi.disconnect(false, false);
            WiFi.mode(WIFI_OFF);
            WiFi.mode(WIFI_STA);
            WiFi.setSleep(false);
            WiFi.setAutoReconnect(true);
            WiFi.setHostname(hostname);
            if (!useDHCP) WiFi.config(local_IP,gateway,subnet,primaryDNS,secondaryDNS);
            WiFi.begin(ssid,password);
        } else if (age >= 60000 && recoveryStage == 0) {
            recoveryStage = 1;
            lastReconnect = millis();
            ++reconnects;
            Serial.println("Network watchdog: reconnect");
            WiFi.reconnect();
        }
    }

}

void telemetryTask(void*) {
    uint32_t lastSend = millis()-1000, retryDelay = 250;
    Delivery active{};
    bool haveActive = false, fromQueue = false;
    for (;;) {
        recoverNetwork();
        if (WiFi.status() != WL_CONNECTED || !strcmp(apiKey,"REPLACE_WITH_COLLECTOR_API_KEY")) {
            vTaskDelay(pdMS_TO_TICKS(500)); continue;
        }
        if (!haveActive) {
            portENTER_CRITICAL(&telemetryMux);
            if (count) { active = pending[head]; haveActive = fromQueue = true; }
            else if (snapshotReady && millis()-lastSend >= 1000) {
                active = {latest, ++sequence}; haveActive = true; fromQueue = false;
            }
            portEXIT_CRITICAL(&telemetryMux);
        }
        if (!haveActive) { vTaskDelay(pdMS_TO_TICKS(20)); continue; }
        const Snapshot& n = active.sample;
        unsigned q; uint32_t a,b,c,lastMs,maxMs; int status;
        portENTER_CRITICAL(&telemetryMux);
        q=count; a=sent; b=failures; c=dropped; status=lastHTTP; lastMs=lastHTTPMs; maxMs=maxHTTPMs;
        portEXIT_CRITICAL(&telemetryMux);
        String bssid = WiFi.BSSIDstr();
        char body[2400];
        snprintf(body,sizeof(body),
            "{\"schema_version\":1,\"device_id\":\"%s\",\"device_type\":\"presence\","
            "\"firmware_version\":\"%s\",\"boot_id\":\"%s\",\"sequence\":%lu,"
            "\"uptime_seconds\":%lu,\"wifi_rssi\":%d,\"data\":{"
            "\"sensor_healthy\":%s,\"zone_valid\":%s,\"zone_presence\":%s,\"raw_presence\":%s,"
            "\"moving\":%s,\"stationary\":%s,\"moving_distance_cm\":%u,"
            "\"stationary_distance_cm\":%u,\"moving_energy\":%u,\"stationary_energy\":%u,"
            "\"presence_event_count\":%lu,\"presence_duration_seconds\":%lu,\"free_heap_bytes\":%lu,\"max_radar_loop_us\":%lu,"
            "\"http_sent\":%lu,\"http_failures\":%lu,\"queued_transitions\":%u,\"dropped_transitions\":%lu,"
            "\"last_http_status\":%d,\"last_http_ms\":%lu,\"max_http_ms\":%lu,"
            "\"wifi_reconnects\":%lu,\"wifi_restarts\":%lu,\"wifi_disconnects\":%lu,\"wifi_disconnect_reason\":%lu,"
            "\"wifi_bssid\":\"%s\",\"wifi_channel\":%d,\"reset_reason\":%d,\"watchdog_reboots\":%lu,\"sample_age_seconds\":%lu}}",
            deviceID,firmwareVersion,bootID,(unsigned long)active.sequence,(unsigned long)n.uptime,n.rssi,
            n.healthKnown?(n.healthy?"true":"false"):"null",
            n.valid?"true":"false",n.valid?(n.occupied?"true":"false"):"null",n.raw?"true":"false",
            n.moving?"true":"false",n.stationary?"true":"false",n.md,n.sd,n.me,n.se,
            (unsigned long)n.events,(unsigned long)n.duration,(unsigned long)n.heap,(unsigned long)n.loopMaxUs,
            (unsigned long)a,(unsigned long)b,q,(unsigned long)c,status,(unsigned long)lastMs,(unsigned long)maxMs,
            (unsigned long)reconnects.load(),(unsigned long)wifiRestarts.load(),(unsigned long)disconnects.load(),(unsigned long)disconnectReason.load(),
            bssid.c_str(),(int)WiFi.channel(),(int)esp_reset_reason(),(unsigned long)watchdogReboots,
            (unsigned long)(esp_timer_get_time()/1000000ULL-n.uptime));
        WiFiClient client;
        HTTPClient http;
        int code = -1;
        uint32_t started = millis();
        if (http.begin(client,collectorURL)) {
            http.setConnectTimeout(3000); http.setTimeout(5000);
            http.addHeader("Content-Type","application/json");
            http.addHeader("X-API-Key",apiKey);
            code = http.POST((uint8_t*)body,strlen(body));
            http.end();
        }
        // Any HTTP response proves the transport reached a server.
        if (code > 0) { lastTransportOK.store(millis()); transportSeen.store(true); }
        bool ok = code >= 200 && code < 300;
        portENTER_CRITICAL(&telemetryMux);
        lastHTTP = code;
        lastHTTPMs = millis()-started;
        if (lastHTTPMs > maxHTTPMs) maxHTTPMs = lastHTTPMs;
        if (ok) {
            ++sent;
            if (fromQueue) { head=(head+1)%QUEUE_SIZE; --count; }
        } else ++failures;
        portEXIT_CRITICAL(&telemetryMux);
        if (ok) { haveActive=false; lastSend=millis(); retryDelay=250; }
        else { vTaskDelay(pdMS_TO_TICKS(retryDelay)); retryDelay=min(retryDelay*2, (uint32_t)5000); }
    }
}

void setup() {

    Serial.begin(115200);

    Serial.printf(
        "\nBasement Radar firmware %s\n",
        firmwareVersion
    );

    loadConfig();
    if (!configPersisted && !saveConfig()) Serial.println("WARNING: could not persist default zone config");
    Serial.printf("Zone: %u-%u cm, energy moving=%u stationary=%u, enter=%lu ms exit=%lu ms\n",
        zoneConfig.minDistanceCm, zoneConfig.maxDistanceCm, zoneConfig.minMovingEnergy, zoneConfig.minStationaryEnergy,
        (unsigned long)zoneConfig.enterDelayMs, (unsigned long)zoneConfig.exitDelayMs);

    Serial1.begin(
        256000, SERIAL_8N1, RADAR_RX, RADAR_TX
    );

    delay(1000);

    if (radar.begin(Serial1)) {
        Serial.println("Radar connected!");
    } else {
        Serial.println("Radar connection failed!");
    }

    recoveryStorageOK = recoveryPrefs.begin("net-recovery", false);
    if (recoveryStorageOK) {
        watchdogReboots = recoveryPrefs.getUInt("reboots", 0);
        rebootUsed = recoveryPrefs.getBool("used", false);
    }
    lastTransportOK.store(millis());
    WiFi.onEvent([](WiFiEvent_t event, WiFiEventInfo_t info) {
        if (event == ARDUINO_EVENT_WIFI_STA_DISCONNECTED) {
            ++disconnects;
            disconnectReason.store(info.wifi_sta_disconnected.reason);
        }
    });
    WiFi.setHostname(hostname);
    WiFi.mode(WIFI_STA);
    WiFi.setSleep(false);
    WiFi.setAutoReconnect(true);

    if (!useDHCP && !WiFi.config(local_IP, gateway, subnet,
                     primaryDNS, secondaryDNS)) {
        Serial.println("Static IP configuration failed!");
    }

    WiFi.begin(ssid, password);

    snprintf(bootID,sizeof(bootID),"%08lx%08lx%08lx%08lx",(unsigned long)esp_random(),(unsigned long)esp_random(),(unsigned long)esp_random(),(unsigned long)esp_random());
    if (xTaskCreatePinnedToCore(telemetryTask,"telemetry",8192,nullptr,1,nullptr,0) != pdPASS) {
        Serial.println("ERROR: telemetry task creation failed");
    }
    if (enableOTA && strcmp(otaPassword,"REPLACE_WITH_OTA_PASSWORD")) {
        ArduinoOTA.setHostname(hostname);
        ArduinoOTA.setPassword(otaPassword);
    }

    Serial.println("Outbound telemetry initialized");
}

// ====================================
// Main loop
// ====================================

void loop() {

    static uint32_t lastRadarUs = micros();
    uint32_t nowUs = micros();
    uint32_t gap = nowUs - lastRadarUs;
    lastRadarUs = nowUs;
    if (gap > maxRadarLoopUs) maxRadarLoopUs = gap;
    radar.read();
    updateZonePresence();
    static uint32_t lastCapture = 0;
    if (millis()-lastCapture >= 20) { lastCapture=millis(); captureTelemetry(); }

    if (WiFi.status() == WL_CONNECTED) {

        if (enableOTA && strcmp(otaPassword,"REPLACE_WITH_OTA_PASSWORD")) ArduinoOTA.handle();

    }

    static bool wasConnected = false;
    bool connected = WiFi.status() == WL_CONNECTED;

    if (connected && !wasConnected) {
        Serial.print("WiFi connected: ");
        Serial.println(WiFi.localIP());
        if (enableOTA && strcmp(otaPassword,"REPLACE_WITH_OTA_PASSWORD")) ArduinoOTA.begin();
    }

    if (!connected && wasConnected) {
        Serial.println("WiFi disconnected");
    }

    wasConnected = connected;
    static uint32_t lastReport = 0;
    if (millis() - lastReport >= 5000) {
        lastReport = millis();
        uint32_t ok, fail, lost, latency; unsigned queued; int status;
        portENTER_CRITICAL(&telemetryMux);
        ok = sent; fail = failures; lost = dropped; queued = count;
        latency = lastHTTPMs; status = lastHTTP;
        portEXIT_CRITICAL(&telemetryMux);
        Serial.printf("Radar=%d Healthy=%d Valid=%d Presence=%d RSSI=%d Heap=%u HTTP=%d Time=%lu ms OK=%lu Fail=%lu Queue=%u Dropped=%lu MaxLoop=%lu us\n",
            radar.isConnected(), sensorHealthy, zoneValid, zonePresence, WiFi.RSSI(), ESP.getFreeHeap(), status,
            (unsigned long)latency, (unsigned long)ok, (unsigned long)fail, queued, (unsigned long)lost, (unsigned long)maxRadarLoopUs);
    }

    delay(1);
}
