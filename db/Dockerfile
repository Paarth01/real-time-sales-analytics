FROM postgres:16-alpine

# Install openssl
RUN apk add --no-cache openssl

# Generate self-signed certificate and key
RUN openssl req -new -x509 -days 3650 -nodes \
    -out /var/lib/postgresql/server.crt \
    -keyout /var/lib/postgresql/server.key \
    -subj "/CN=sales-postgres"

# Set permissions and ownership
RUN chown postgres:postgres /var/lib/postgresql/server.crt /var/lib/postgresql/server.key && \
    chmod 600 /var/lib/postgresql/server.key && \
    chmod 644 /var/lib/postgresql/server.crt
