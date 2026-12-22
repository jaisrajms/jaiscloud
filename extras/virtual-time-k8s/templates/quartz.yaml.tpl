apiVersion: v1
kind: ConfigMap
metadata:
  name: vt-quartz-launch
  namespace: ${VT_NAMESPACE}
data:
  run.sh: |
    #!/bin/sh
    set -eu
    ${VT_QUARTZ_CMD}
---
apiVersion: apps/v1
kind: Deployment
metadata:
  name: quartz-fixture
  namespace: ${VT_NAMESPACE}
spec:
  replicas: 1
  selector:
    matchLabels:
      app: quartz-fixture
  template:
    metadata:
      labels:
        app: quartz-fixture
    spec:
      containers:
        - name: quartz-fixture
          image: ${VT_QUARTZ_IMAGE}
          imagePullPolicy: IfNotPresent
          command: ["/bin/sh", "/opt/vt/launch/run.sh"]
          env:
            - name: JAVA_TOOL_OPTIONS
              value: "${VT_JAVA_TOOL_OPTIONS}"
            - name: VT_AGENT_ENDPOINT
              value: "https://vt-authority.${VT_NAMESPACE}.svc.cluster.local:8443"
            - name: VT_AGENT_WORLD
              value: "${VT_WORLD}"
            - name: VT_AGENT_PARTICIPANT
              value: "${VT_PARTICIPANT}"
            - name: VT_AGENT_TOKEN
              valueFrom:
                secretKeyRef:
                  name: vt-token
                  key: token
            - name: VT_AGENT_STRICT
              value: "true"
            - name: VT_AGENT_STARTUP_TIMEOUT_MS
              value: "20000"
          volumeMounts:
            - name: launch
              mountPath: /opt/vt/launch
              readOnly: true
            - name: agent
              mountPath: /opt/vt/agent
              readOnly: true
            - name: tls
              mountPath: /etc/vt/tls
              readOnly: true
            - name: auth
              mountPath: /etc/vt/auth
              readOnly: true
      volumes:
        - name: launch
          configMap:
            name: vt-quartz-launch
            defaultMode: 0755
        - name: agent
          configMap:
            name: vt-agent
        - name: tls
          secret:
            secretName: vt-tls
        - name: auth
          secret:
            secretName: vt-token
