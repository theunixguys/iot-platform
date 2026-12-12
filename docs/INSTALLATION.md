# Installation

Reference environment: Ubuntu 26.04.1, Python 3.14.4, InfluxDB 1.6.7~rc0 (InfluxQL), Grafana 13.3.1. Other versions are not qualified. Install Python with venv support, InfluxDB 1.x and Grafana separately using their supported installation procedures.

Create a dedicated service account and copy the collector directory to `/home/iot` (the Python files must be directly inside it).

```sh
sudo adduser --disabled-password --gecos '' iot
sudo cp -R collector/. /home/iot/
sudo chown -R iot:iot /home/iot
sudo -iu iot
cd /home/iot
python3 -m venv venv
. venv/bin/activate
pip install -r requirements.lock.txt
cp config.example.json config.json
cp .env.example .env
chmod 600 .env
mkdir -p data
openssl rand -hex 32
```

Put the generated secret in `.env` and the sensor secrets header. Set a Discord webhook if desired; otherwise disable the example notification rules and availability notifications. Initialize InfluxDB using `deploy/influx-init.sql` with the `influx` CLI. Start manually:

```sh
set -a; . ./.env; set +a
uvicorn collector:app --host 0.0.0.0 --port 8090 --no-access-log
```

Check `curl http://127.0.0.1:8090/health`. Stop the manual process before installing the systemd unit from `deploy/`. Allow TCP 8090 only from trusted sensor networks. Do not expose it to the internet. See firmware and Grafana READMEs for the remaining setup.
