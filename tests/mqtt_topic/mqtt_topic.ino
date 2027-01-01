// Loop an MQTT PUBLISH back into the subscriber without a broker or Wi-Fi.
#include <Arduino.h>
#include <HydroServerMQTTClient.h>
#include <assert.h>

class LoopbackClient : public Client {
  uint8_t bytes[256];
  size_t next = 0, used = 0;

public:
  int connect(IPAddress, uint16_t) override { return 1; }
  int connect(const char *, uint16_t) override { return 1; }
  uint8_t connected() override { return 1; }
  operator bool() override { return true; }
  void stop() override {}
  void flush() override {}
  size_t write(uint8_t b) override { return write(&b, 1); }
  size_t write(const uint8_t *data, size_t n) override {
    if (next == used)
      next = used = 0;
    if (n > sizeof(bytes) - used)
      return 0;
    memcpy(bytes + used, data, n);
    used += n;
    return n;
  }
  int available() override { return used - next; }
  int peek() override { return available() ? bytes[next] : -1; }
  int read() override { return available() ? bytes[next++] : -1; }
  int read(uint8_t *data, size_t n) override {
    size_t count = 0;
    while (count < n && available())
      data[count++] = read();
    return count;
  }
};

LoopbackClient transport;
MqttClient publisher(transport);
HydroServerMQTTClient subscriber(transport);

float temperature;
bool received;

void receive(int) {
  received = true;
  subscriber.deserializePayload();
  temperature = subscriber.getLatestValueofTopic("temperature");
}

void publish(const char *topic, const char *payload) {
  received = false;
  publisher.beginMessage(topic);
  publisher.print(payload);
  publisher.endMessage();
  subscriber.poll();
  assert(received);
}

void setup() {
  subscriber.setSiteCode("site");
  subscriber.onMessage(receive);

  publish("site/temperature",
          R"({"Datastream": {"@iot.id": "uuidtemperature"}, "result": 24.9, )"
          R"("phenomenonTime": "2026-08-06T18:12:05Z"})");
  assert(temperature == 24.9f);
  assert(isnan(subscriber.getLatestValueofTopic("pressure")));

  publish("site/pressure", R"({"result":0})");
  assert(subscriber.getLatestValueofTopic("pressure") == 0.0f);
  assert(isnan(temperature));

  publish("site2/temperature", R"({"result":23.39})");
  assert(isnan(temperature));

  publish("site/temperature", "{}");
  assert(isnan(temperature));

  publish("site/temperature", "{");
  assert(isnan(temperature));
}

void loop() {}
