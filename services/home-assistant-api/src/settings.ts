export interface LakeSettings {
  catalogUri: string;
  s3Endpoint: string;
  s3Region: string;
  minioRootUser: string;
  minioRootPassword: string;
}

export interface Settings {
  homeAssistantApiToken: string;
  lake: LakeSettings;
}

function required(environment: NodeJS.ProcessEnv, name: string): string {
  const value = environment[name];
  if (!value) {
    throw new Error(`${name} must be configured`);
  }
  return value;
}

export function loadSettings(environment: NodeJS.ProcessEnv = process.env): Settings {
  return {
    homeAssistantApiToken: required(environment, 'HOME_ASSISTANT_API_TOKEN'),
    lake: {
      catalogUri: required(environment, 'ICEBERG_CATALOG_URI'),
      s3Endpoint: required(environment, 'S3_ENDPOINT'),
      s3Region: required(environment, 'S3_REGION'),
      minioRootUser: required(environment, 'MINIO_ROOT_USER'),
      minioRootPassword: required(environment, 'MINIO_ROOT_PASSWORD')
    }
  };
}
