/**
 * EWS HYDROVISION MUSI - 24/7 CLOUD LOGGER WORKER
 * Berjalan mandiri di Cloud untuk menangkap data MQTT,
 * merata-ratakan sampel 5 menit, dan menyimpannya ke Google Sheets.
 */

const mqtt = require("mqtt");
const axios = require("axios");

// ========================================================
// 1. KONFIGURASI SISTEM
// ========================================================
const MQTT_BROKER = "mqtt://broker.hivemq.com:1883";
const TOPIC_TELEMETRY = "ews/musi/telemetri";
const GSHEET_WEBAPP_URL = "https://script.google.com/macros/s/AKfycbxdI6_nWo9qzFERMl-nePahLBUj8VqK4fYdtZfWR4Bmj1pSZwJfJ5cT3a8UCYeiQGPc/exec";

// Buffer Penampung Sampel 5 Menit
let batchSamples = {
  phSum: 0,
  turbSum: 0,
  vbatSum: 0,
  vpanSum: 0,
  tempSum: 0,
  relayStatusLast: "BATERAI/SOLAR",
  count: 0
};

let lastLogTime = Date.now();

// ========================================================
// 2. KONEKSI KE BROKER HIVEMQ
// ========================================================
console.log("[SERVER] Menghubungkan ke Broker HiveMQ...");
const client = mqtt.connect(MQTT_BROKER);

client.on("connect", () => {
  console.log("[SERVER] Terhubung ke Broker HiveMQ!");
  client.subscribe(TOPIC_TELEMETRY, (err) => {
    if (!err) {
      console.log(`[SERVER] Sukses subscribe ke topik: ${TOPIC_TELEMETRY}`);
    } else {
      console.error("[SERVER] Gagal subscribe topik:", err);
    }
  });
});

client.on("message", (topic, message) => {
  try {
    const data = JSON.parse(message.toString());

    // 1. Filter Software Solar Panel (Hilangkan backfeed baterai saat malam/redup)
    let rawVpan = (data.v_pan !== undefined) ? data.v_pan : 0;
    let vBat = (data.v_bat !== undefined) ? data.v_bat : 0;
    let filteredVPan = rawVpan;

    if (rawVpan <= (vBat + 0.30) && Math.abs(rawVpan - vBat) <= 0.25) {
      filteredVPan = 0.0;
    }

    // 2. Akumulasi Data Sampel Tiap Detik
    if (data.ph !== undefined && data.turb !== undefined) {
      batchSamples.phSum += data.ph;
      batchSamples.turbSum += data.turb;
      batchSamples.vbatSum += vBat;
      batchSamples.vpanSum += filteredVPan;
      batchSamples.tempSum += (data.temp_esp || 0);
      batchSamples.relayStatusLast = data.relay ? "PLN" : "BATERAI/SOLAR";
      batchSamples.count += 1;

      console.log(`[SAMPLE #${batchSamples.count}] pH: ${data.ph.toFixed(2)} | Turb: ${data.turb.toFixed(1)} NTU | VBat: ${vBat.toFixed(2)}V | VPan: ${filteredVPan.toFixed(2)}V`);
    }

    // 3. Cek Apakah Sudah 5 Menit (300.000 ms)
    const now = Date.now();
    if (now - lastLogTime >= 300000 && batchSamples.count > 0) {
      lastLogTime = now;
      sendAverageToGoogleSheets();
    }

  } catch (err) {
    console.error("[SERVER] Error parsing pesan MQTT:", err.message);
  }
});

client.on("error", (err) => {
  console.error("[SERVER] MQTT Error:", err);
});

// ========================================================
// 3. PENGIRIMAN RATA-RATA KE GOOGLE SHEETS
// ========================================================
async function sendAverageToGoogleSheets() {
  if (batchSamples.count === 0) return;

  const totalCount = batchSamples.count;
  const avgPh = batchSamples.phSum / totalCount;
  const avgTurb = batchSamples.turbSum / totalCount;
  const avgVbat = batchSamples.vbatSum / totalCount;
  const avgVpan = batchSamples.vpanSum / totalCount;
  const avgTemp = batchSamples.tempSum / totalCount;

  // Hitung Dosis Murni ML tanpa batas bawah terkunci
  let avgDosis = 63.8948 + (-3.5321 * avgPh) + (0.071557 * avgTurb);
  if (avgDosis < 0) avgDosis = 0;

  const payload = new URLSearchParams({
    ph: avgPh.toFixed(2),
    turbidity: avgTurb.toFixed(1),
    koagulan: avgDosis.toFixed(2),
    v_bat: avgVbat.toFixed(2),
    v_panel: avgVpan.toFixed(2),
    relay: batchSamples.relayStatusLast,
    temp_esp: avgTemp.toFixed(1)
  });

  console.log(`[GSHEETS] Mengirim rata-rata dari ${totalCount} sampel ke Spreadsheet...`);

  try {
    const response = await axios.post(GSHEET_WEBAPP_URL, payload.toString(), {
      headers: { "Content-Type": "application/x-www-form-urlencoded" }
    });
    console.log(`[GSHEETS] Sukses terkirim! Status: ${response.status}`);
  } catch (err) {
    console.error("[GSHEETS] Gagal mengirim data:", err.message);
  }

  // Reset Buffer untuk siklus 5 menit berikutnya
  batchSamples.phSum = 0;
  batchSamples.turbSum = 0;
  batchSamples.vbatSum = 0;
  batchSamples.vpanSum = 0;
  batchSamples.tempSum = 0;
  batchSamples.count = 0;
}