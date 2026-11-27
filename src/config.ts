import { z } from "zod";

const booleanValue = z.string().default("false").transform((value) => value.toLowerCase() === "true");
const schema = z.object({
  PORT: z.coerce.number().int().positive().default(8080),
  DB_HOST: z.string().min(1),
  DB_PORT: z.coerce.number().int().positive().default(5433),
  DB_NAME: z.string().default("research"),
  DB_SSLMODE: z.enum(["disable", "require"]).default("disable"),
  DB_USER: z.string().min(1),
  DB_PASSWORD: z.string(),
  KAFKA_BROKERS: z.string().min(1),
  KAFKA_SECURITY_PROTOCOL: z.enum(["PLAINTEXT", "SASL_PLAINTEXT", "SASL_SSL"]).default("SASL_PLAINTEXT"),
  KAFKA_SASL_MECHANISM: z.enum(["plain", "scram-sha-256", "scram-sha-512"]).default("scram-sha-256"),
  KAFKA_SASL_USERNAME: z.string().default(""),
  KAFKA_SASL_PASSWORD: z.string().default(""),
  SCHEDULER_POLL_MS: z.coerce.number().int().min(5000).default(30000),
  HTTP_TIMEOUT_MS: z.coerce.number().int().min(1000).default(30000),
  HTTP_MAX_RESPONSE_BYTES: z.coerce.number().int().min(1024).default(10485760),
  HTTP_MAX_RUN_BYTES: z.coerce.number().int().min(1024).default(26214400),
  VAULT_ADDR: z.string().url().default("http://vault.vault.svc.cluster.local:8200"),
  VAULT_KUBERNETES_ROLE: z.string().min(1).default("research-data-platform"),
  VAULT_TOKEN_FILE: z.string().min(1).default("/var/run/secrets/kubernetes.io/serviceaccount/token"),
  ARTIFACT_STAGING_PATH: z.string().min(1).default("/var/lib/research-artifacts"),
  INLINE_MAX_BYTES: z.coerce.number().int().positive().default(262144),
  RESEARCH_RULES_ENABLED: booleanValue,
  RESEARCH_RULES_BASE_URL: z.string().url().default("http://kie-server-auth-proxy.drools.svc.cluster.local:8080/kie-server/services/rest/server"),
  RESEARCH_RULES_CONTAINER_ID: z.string().min(1).default("research-policy"),
  RESEARCH_RULES_SESSION: z.string().min(1).default("research-policy-ksession"),
  RESEARCH_RULES_TIMEOUT_MS: z.coerce.number().int().positive().default(5000)
});

const parsed = schema.parse(process.env);
export const config = {
  ...parsed,
  kafkaBrokers: parsed.KAFKA_BROKERS.split(",").map((value) => value.trim()).filter(Boolean)
};
