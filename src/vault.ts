import { readFile } from "node:fs/promises";
import { config } from "./config.js";

type VaultLoginResponse = {
  auth?: { client_token?: string; lease_duration?: number };
};

type VaultSecretResponse = {
  data?: { data?: Record<string, unknown> };
};

let cachedToken: { value: string; expiresAt: number } | null = null;

function flatSecretName(reference: string): string {
  if (!/^secret\/(?:research-api|research-source)-[A-Za-z0-9_-]+$/.test(reference)) {
    throw new Error("credential reference must be a flat secret/research-api-<name> or secret/research-source-<name> path");
  }
  return reference.slice("secret/".length);
}

async function vaultRequest<T>(path: string, init: RequestInit): Promise<T> {
  const response = await fetch(new URL(path, config.VAULT_ADDR), {
    ...init,
    signal: AbortSignal.timeout(config.HTTP_TIMEOUT_MS),
  });
  if (!response.ok) throw new Error(`Vault request failed with HTTP ${response.status}`);
  return response.json() as Promise<T>;
}

async function clientToken(): Promise<string> {
  if (cachedToken && cachedToken.expiresAt > Date.now() + 30_000) return cachedToken.value;
  const jwt = (await readFile(config.VAULT_TOKEN_FILE, "utf8")).trim();
  if (!jwt) throw new Error("Kubernetes service-account token is empty");
  const login = await vaultRequest<VaultLoginResponse>("/v1/auth/kubernetes/login", {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ role: config.VAULT_KUBERNETES_ROLE, jwt }),
  });
  const value = login.auth?.client_token;
  if (!value) throw new Error("Vault Kubernetes login returned no client token");
  const leaseSeconds = Math.max(60, login.auth?.lease_duration ?? 300);
  cachedToken = { value, expiresAt: Date.now() + leaseSeconds * 1000 };
  return value;
}

export async function readCredentialValue(reference: string): Promise<string> {
  const secretName = flatSecretName(reference);
  const token = await clientToken();
  const secret = await vaultRequest<VaultSecretResponse>(`/v1/secret/data/${encodeURIComponent(secretName)}`, {
    headers: { "x-vault-token": token },
  });
  const values = secret.data?.data ?? {};
  const value = values.value;
  if (Object.keys(values).length !== 1 || typeof value !== "string" || !value) {
    throw new Error(`Vault secret ${reference} must contain one non-empty key named value`);
  }
  return value;
}
