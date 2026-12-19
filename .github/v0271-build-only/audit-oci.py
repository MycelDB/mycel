import hashlib
import json
import re
import sys
import tarfile

path, metadata, source, context, build_identity = sys.argv[1:]

def need(condition, message):
    if not condition:
        raise ValueError(message)

with tarfile.open(path, 'r:') as archive:
    members = {}
    for item in archive.getmembers():
        name = item.name.removeprefix('./').rstrip('/')
        need(name not in members, 'duplicate OCI archive member')
        if item.isdir():
            need(name in {'', 'blobs', 'blobs/sha256'}, 'unexpected OCI directory')
            continue
        need(item.isfile() and (name in {'index.json', 'oci-layout'} or re.fullmatch(r'blobs/sha256/[0-9a-f]{64}', name)), 'unexpected OCI archive member')
        members[name] = item

    seen = set()
    def load(desc, decode=True):
        digest = desc['digest']
        need(re.fullmatch(r'sha256:[0-9a-f]{64}', digest), 'invalid digest')
        name = 'blobs/sha256/' + digest[7:]
        m = members[name]
        need(m.size == desc['size'], 'descriptor size mismatch')
        with archive.extractfile(m) as reader:
            if decode:
                need(m.size <= 8*1024*1024, 'JSON descriptor too large')
                data = reader.read()
                computed = hashlib.sha256(data).hexdigest()
            elif name not in seen:
                hasher = hashlib.sha256()
                for block in iter(lambda: reader.read(1024*1024), b''):
                    hasher.update(block)
                computed = hasher.hexdigest()
            else:
                return None
        need(computed == digest[7:], 'descriptor content mismatch')
        seen.add(name)
        return json.loads(data) if decode else None

    idx = json.load(archive.extractfile(members['index.json']))
    entries = idx['manifests']
    need(idx['schemaVersion'] == 2 and len(entries) == 1, 'archive must name exactly one platform index')
    entry = entries[0]
    need(entry['mediaType'] == 'application/vnd.oci.image.index.v1+json', 'outer descriptor must reference OCI index')
    with open(metadata) as meta:
        need(json.load(meta)['containerimage.digest'] == entry['digest'], 'build metadata/OCI digest mismatch')
    index = load(entry)
    need(index['schemaVersion'] == 2 and len(index['manifests']) == 4, 'expected two native and two provenance descriptors')
    platforms, attestations = {}, {}
    for d in index['manifests']:
        need(d['mediaType'] == 'application/vnd.oci.image.manifest.v1+json', 'unexpected child manifest type')
        manifest = load(d)
        need(manifest['schemaVersion'] == 2 and manifest['layers'], 'invalid child manifest')
        config = load(manifest['config'])
        for layer in manifest['layers']:
            load(layer, decode=False)
        os = d['platform']['os']
        arch = d['platform']['architecture']
        if os == arch == 'unknown':
            ann = d['annotations']
            subject = ann['vnd.docker.reference.digest']
            need(ann['vnd.docker.reference.type'] == 'attestation-manifest' and subject not in attestations, 'invalid attestation descriptor')
            need(all(x['mediaType'] == 'application/vnd.in-toto+json' for x in manifest['layers']), 'unexpected side-manifest content')
            attestations[subject] = d['digest']
            continue
        need(os == 'linux' and arch in {'amd64', 'arm64'} and arch not in platforms, 'unexpected/repeated native platform')
        need(config['os'] == os and config['architecture'] == arch, 'image config platform differs')
        labels = config['config']['Labels']
        need(all(labels.get(k) == v for k,v in {
            'org.opencontainers.image.source': 'https://github.com/MycelDB/mycel',
            'org.opencontainers.image.revision': source,
            'io.myceldb.source.dirty': 'false',
            'io.myceldb.build.context-digest': context,
            'io.myceldb.build.command': build_identity,
        }.items()), 'native image labels differ')
        platforms[arch] = {'manifestDigest': d['digest'], 'configDigest': manifest['config']['digest']}
    need(platforms.keys() == {'amd64','arm64'}, 'incomplete native platforms')
    need(attestations.keys() == {x['manifestDigest'] for x in platforms.values()}, 'attestation subjects differ')
    need(seen == set(members) - {'index.json','oci-layout'}, 'unreferenced OCI archive content')
    print(json.dumps({'indexDigest':entry['digest'], 'platforms':platforms,
                      'provenanceManifests':attestations, 'verifiedBlobs':len(seen)},sort_keys=True))
