import { createApp } from './app.js';
import { DuckDbIcebergWindowReader } from './iceberg-reader.js';
import { loadSettings } from './settings.js';

const settings = loadSettings();
const reader = await DuckDbIcebergWindowReader.create(settings.lake);
const app = createApp({
  homeAssistantApiToken: settings.homeAssistantApiToken,
  reader
});

app.listen(8000, '0.0.0.0', () => {
  console.log('Home Assistant API listening on port 8000');
});
