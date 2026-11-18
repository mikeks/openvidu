"""Generate private per-AS keys/configuration locally; never contacts or changes a server."""
import argparse, json, pathlib, secrets
from urllib.parse import urlparse

parser = argparse.ArgumentParser()
parser.add_argument('--server', type=int, required=True)
parser.add_argument('--production-api', required=True)
parser.add_argument('--test-api', required=True)
parser.add_argument('--output', type=pathlib.Path, required=True)
args = parser.parse_args()
if args.server <= 0:
    parser.error('server must be positive')
for url in [args.production_api, args.test_api]:
    parsed = urlparse(url)
    if parsed.scheme != 'https' or not parsed.hostname or parsed.username or parsed.password or parsed.query or parsed.fragment:
        parser.error('API bases must be HTTPS URLs without credentials, query or fragment')
args.output.mkdir(parents=True, exist_ok=True)
registry_path = args.output / 'sources.json'
# Refuse accidental key rotation. To provision another node reuse the AS keys, changing only serverNum.
if registry_path.exists():
    parser.error('sources.json already exists; reuse existing keys, do not regenerate them')
sources = []
for source_id, label, base in [(1, 'production', args.production_api), (2, 'test', args.test_api)]:
    key = secrets.token_hex(32)
    source = {'sourceId': source_id, 'key': key,
              'snapshotUrl': base.rstrip('/') + '/Api/Bots/GetAudioRooms.ashx?serverNum=' + str(args.server),
              'resultUrl': base.rstrip('/') + '/Api/Bots/AudioResult.ashx?serverNum=' + str(args.server)}
    sources.append(source)
    fragment = args.output / (label + '-config.fragment.json')
    with fragment.open('x', encoding='utf-8') as out:
        json.dump({'BotAudioSourceId': source_id, 'BotAudioSourceKey': key}, out, indent=2)
    fragment.chmod(0o600)
with registry_path.open('x', encoding='utf-8') as out:
    json.dump(sources, out, indent=2)
registry_path.chmod(0o600)
print('Prepared private source registry and AS config fragments. No services or active configs changed.')
