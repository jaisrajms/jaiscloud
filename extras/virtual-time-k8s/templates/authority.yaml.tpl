apiVersion: v1
kind: Service
metadata:
  name: vt-authority
  namespace: ${VT_NAMESPACE}
spec:
  selector:
    app: vt-authority
  ports:
    - name: https
      port: 8443
      targetPort: 8443
---
apiVersion: apps/v1
kind: Deployment
metadata:
  name: vt-authority
  namespace: ${VT_NAMESPACE}
spec:
  replicas: 1
  selector:
    matchLabels:
      app: vt-authority
  template:
    metadata:
      labels:
        app: vt-authority
    spec:
      containers:
        - name: vt-authority
          image: ${VT_AUTHORITY_IMAGE}
          imagePullPolicy: IfNotPresent
          args:
            - "-addr=0.0.0.0:8443"
            - "-tls-cert=/etc/vt/tls/tls.crt"
            - "-tls-key=/etc/vt/tls/tls.key"
            - "-world=${VT_WORLD}"
            - "-participant=${VT_PARTICIPANT}"
            - "-token=$(VT_AUTHORITY_TOKEN)"
            - "-start-time=${VT_START_TIME}"
          env:
            - name: VT_AUTHORITY_TOKEN
              valueFrom:
                secretKeyRef:
                  name: vt-token
                  key: token
          ports:
            - name: https
              containerPort: 8443
          readinessProbe:
            httpGet:
              path: /v1/status
              port: 8443
              scheme: HTTPS
            initialDelaySeconds: 2
            periodSeconds: 2
          volumeMounts:
            - name: tls
              mountPath: /etc/vt/tls
              readOnly: true
      volumes:
        - name: tls
          secret:
            secretName: vt-tls
