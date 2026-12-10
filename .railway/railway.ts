import { defineRailway, github, project, service, volume } from "railway/iac";

// This repository owns only the Watchtower service and its volume. The
// NetOrcs project is shared with other repositories, each with its own
// partial; nothing else is declared here, so this partial never deletes it.
export const partial = "watchtower";

export default defineRailway(() => {
  const watchtowerVolume = volume("watchtower-volume", {
    alerts: { usage: { "100": {}, "80": {}, "95": {} } },
    allowOnlineResize: true,
    region: "europe-west4-drams3a",
    sizeMB: 50000,
  });

  const Watchtower = service("Watchtower", {
    source: github("TellurianCorp/Watchtower", { branch: "main", checkSuites: false }),
    build: { buildEnvironment: "V3", builder: "DOCKERFILE", dockerfilePath: "/Dockerfile" },
    replicas: { "europe-west4-drams3a": 1 },
    // Five retries, not Railway's default ten: carried over from railway.toml.
    deploy: { restartPolicyType: "ON_FAILURE", restartPolicyMaxRetries: 5 },
    networking: { privateNetworkEndpoint: "watchtower" },
    volumeMounts: { "/data": watchtowerVolume },
    groupId: "DevOPS",
  });

  return project("NetOrcs", {
    variables: { managed: false },
    resources: [watchtowerVolume, Watchtower],
  });
});
