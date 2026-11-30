# Defaults shared by the repro scripts. Override any of them in the environment.
: "${TRINO_CONTAINER:=trino-repro}"            # Trino container the repros run against
: "${TRINO_IMAGE:=trinodb/trino:484}"           # image for repros that start their own Trino
: "${TRINO_URL:=jdbc:trino://localhost:18080}"  # JDBC URL of TRINO_CONTAINER
: "${TRINO_HTTP:=http://localhost:18080}"       # HTTP URL of TRINO_CONTAINER
: "${TRINO_JDBC_JAR:=/tmp/trino-repro/jdbc/trino-jdbc-484.jar}"  # downloaded from Maven Central if missing
: "${REPROS:=$(cd "$(dirname "${BASH_SOURCE[0]}")/../repros" && pwd)}"
export TRINO_CONTAINER TRINO_IMAGE TRINO_URL TRINO_HTTP TRINO_JDBC_JAR REPROS
