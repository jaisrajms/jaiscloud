apiVersion: v1
kind: Service
metadata:
  name: jaiscloud
  namespace: ${VT_NAMESPACE}
spec:
  selector:
    app: jaiscloud
  ports:
    - name: http
      port: 8080
      targetPort: 8080
---
apiVersion: apps/v1
kind: Deployment
metadata:
  name: jaiscloud
  namespace: ${VT_NAMESPACE}
spec:
  replicas: 1
  selector:
    matchLabels:
      app: jaiscloud
  template:
    metadata:
      labels:
        app: jaiscloud
    spec:
      containers:
        - name: jaiscloud
          image: ${VT_JAISCLOUD_IMAGE}
          imagePullPolicy: IfNotPresent
          args:
            - "start"
            - "--port=8080"
            - "--ephemeral"
            - "--time-mode=virtual"
            - "--time-source-url=https://vt-authority.${VT_NAMESPACE}.svc.cluster.local:8443"
            - "--time-world=${VT_WORLD}"
            - "--time-participant-id=${VT_JAISCLOUD_PARTICIPANT}"
            - "--time-source-ca-file=/etc/vt/ca/ca.crt"
            - "--log-level=error"
          env:
            - name: JAISCLOUD_TIME_SOURCE_TOKEN_FILE
              value: /etc/vt/auth/token
          ports:
            - name: http
              containerPort: 8080
          readinessProbe:
            httpGet:
              path: /_jaiscloud/ready
              port: 8080
            initialDelaySeconds: 2
            periodSeconds: 2
          livenessProbe:
            httpGet:
              path: /_jaiscloud/health
              port: 8080
            initialDelaySeconds: 5
            periodSeconds: 5
          volumeMounts:
            - name: ca
              mountPath: /etc/vt/ca
              readOnly: true
            - name: auth
              mountPath: /etc/vt/auth
              readOnly: true
      volumes:
        - name: ca
          secret:
            secretName: vt-tls
            items:
              - key: ca.crt
                path: ca.crt
        - name: auth
          secret:
            secretName: vt-token
            items:
              - key: token
                path: token
