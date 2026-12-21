#!/usr/bin/env python3
"""Matched Sidekiq protocol benchmark against owned, limited Docker servers."""
import argparse
import os
import json
import platform
from pathlib import Path
import secrets
import subprocess
import time

from benchmark_lists import Client


def docker(*args, timeout=120):
    return subprocess.check_output(['docker', *map(str, args)], text=True, timeout=timeout).strip()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--output-dir', type=Path, required=True)
    parser.add_argument('--kiqme-image', default='kiqme-startup:final-v2')
    parser.add_argument('--redis-image', default='redis:8')
    parser.add_argument('--benchmark-image', default='redis/sidekiq-benchmark')
    parser.add_argument('--trials', type=int, default=3)
    parser.add_argument('--jobs', type=int, default=50000)
    parser.add_argument('--workers', default='10,50,100,200')
    args = parser.parse_args()
    if min(args.trials, args.jobs) < 1:
        parser.error('trials and jobs must be positive')
    workers = [int(x) for x in args.workers.split(',')]
    if not workers or min(workers) < 1:
        parser.error('workers must be positive')
    args.output_dir.mkdir(parents=True, exist_ok=False)
    images = {k: json.loads(docker('image', 'inspect', v))[0]['Id'] for k, v in
              [('kiqme', args.kiqme_image), ('redis', args.redis_image),
               ('benchmark', args.benchmark_image)]}
    report = {'passed': False, 'images': images, 'machine': platform.platform(),
              'config': {k: str(v) if isinstance(v, Path) else v for k, v in vars(args).items()},
              'memory_bytes': 128 * 1024**2, 'swap_bytes': 0, 'cpus': 2,
              'runs': []}
    run_id = secrets.token_hex(6)
    variants = ['kiqme-memory', 'redis-memory', 'kiqme-redb', 'redis-always', 'redis-everysec']

    def save():
        target = args.output_dir / 'results.json'
        temporary = target.with_suffix('.tmp')
        temporary.write_text(json.dumps(report, indent=2) + '\n')
        temporary.replace(target)

    save()
    for trial in range(args.trials):
        order = variants[trial:] + variants[:trial]
        if trial % 2:
            order = list(reversed(order))
        for variant in order:
            directory = (args.output_dir / f'{trial}-{variant}').resolve()
            directory.mkdir()
            name = f'kiqme-skb-{run_id}-{trial}-{variant}'
            bench_name = name + '-client'
            is_kiqme = variant.startswith('kiqme')
            if is_kiqme:
                server_args = ['--bind', '0.0.0.0:6380', '--max-connections', '512',
                               '--cache-bytes', '16777216', '--max-frame', '1048576',
                               '--max-args', '4096']
                if variant == 'kiqme-redb':
                    server_args += ['--data', '/data/store.redb']
                entry = ['--entrypoint', '/usr/local/bin/kiqme']
            else:
                policy = variant.removeprefix('redis-')
                server_args = ['--bind', '0.0.0.0', '--port', '6380', '--protected-mode', 'no',
                               '--save', '', '--dir', '/data', '--appendonly',
                               'no' if policy == 'memory' else 'yes', '--appendfsync',
                               'everysec' if policy == 'memory' else policy,
                               '--auto-aof-rewrite-percentage', '0']
                entry = ['--entrypoint', 'redis-server']
            command = ['run', '--detach', '--name', name, '--memory', str(report['memory_bytes']),
                       '--memory-swap', str(report['memory_bytes']), '--cpus', '2',
                       '--pids-limit', '512', '--user', f'{os.getuid()}:{os.getgid()}', '--env', 'MALLOC_ARENA_MAX=2',
                       '--mount', f'type=bind,source={directory},target=/data',
                       '--publish', '127.0.0.1::6380', *entry,
                       images['kiqme' if is_kiqme else 'redis'], *server_args]
            client = None
            run = {'trial': trial, 'variant': variant, 'server_command': ['docker', *command]}
            report['runs'].append(run)
            try:
                docker(*command)
                info = json.loads(docker('inspect', name))[0]
                run['host_config'] = {k: info['HostConfig'][k] for k in ['Memory', 'MemorySwap', 'NanoCpus', 'PidsLimit']}
                assert run['host_config']['Memory'] == run['host_config']['MemorySwap'] == report['memory_bytes']
                assert run['host_config']['NanoCpus'] == 2000000000
                port = int(info['NetworkSettings']['Ports']['6380/tcp'][0]['HostPort'])
                deadline = time.monotonic() + 30
                while True:
                    try:
                        client = Client(port)
                        assert client.request('PING') == b'PONG'
                        break
                    except (ConnectionError, RuntimeError):
                        if client is not None:
                            client.close()
                            client = None
                        if time.monotonic() > deadline:
                            raise TimeoutError('server readiness')
                        time.sleep(.05)
                run['server_info'] = client.request('INFO', 'server').decode()
                if not is_kiqme:
                    config = client.request('CONFIG', 'GET', 'appendonly', 'appendfsync', 'save', 'auto-aof-rewrite-percentage')
                    config = dict(zip([x.decode() for x in config[::2]], [x.decode() for x in config[1::2]]))
                    assert config['appendonly'] == ('no' if policy == 'memory' else 'yes')
                    assert config['appendfsync'] == ('everysec' if policy == 'memory' else policy)
                    assert config['save'] == '' and config['auto-aof-rewrite-percentage'] == '0'
                    run['redis_config'] = config
                cmd = ['docker', 'run', '--rm', '--name', bench_name, '--network', 'host', images['benchmark'],
                       '--url', f'redis://127.0.0.1:{port}/0', '--tag', variant,
                       '--workers', args.workers, '--jobs', str(args.jobs), '--warmup-jobs', '0',
                       '--payload-size', '6', '--timeout', '120', '--quiet', '--output', '-']
                run['benchmark_command'] = cmd
                started = time.monotonic()
                with (directory / 'benchmark.log').open('w') as log:
                    subprocess.run(cmd, stdout=log, stderr=subprocess.STDOUT, check=True, timeout=900)
                run['wall_seconds_including_prefill'] = time.monotonic() - started
                raw = (directory / 'benchmark.log').read_text()
                run['benchmark'] = json.loads(raw[raw.index('{'):])
                results = run['benchmark']['results']
                assert [x['workers'] for x in results] == workers
                assert all(x['errors'] == 0 and not x['timed_out'] and x['total_jobs'] == args.jobs
                           and x['latency_us']['total_count'] == args.jobs for x in results)
                assert client.request('LLEN', 'queue:default') == 0
                run['stats'] = docker('stats', '--no-stream', '--format', '{{json .}}', name)
                state = json.loads(docker('inspect', name))[0]['State']
                assert state['Running'] and not state['OOMKilled']
                run['state_before_cleanup'] = state
                run['passed'] = True
                print(trial, variant, [(x['workers'], round(x['jobs_per_sec'])) for x in results], flush=True)
            finally:
                if client is not None:
                    client.close()
                subprocess.run(['docker', 'rm', '-f', bench_name], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, check=False)
                owned = subprocess.run(['docker', 'logs', name], capture_output=True, text=True, check=False)
                (directory / 'server.log').write_text(owned.stdout + owned.stderr)
                subprocess.run(['docker', 'rm', '-f', name], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, check=False)
                save()
    report['passed'] = True
    save()


if __name__ == '__main__':
    main()
