"""Install per-user macOS supervisors for the two AVideo background services."""
import os
from pathlib import Path
import plistlib
import subprocess
import sys

ROOT = Path(__file__).resolve().parent.parent
AGENTS = Path.home() / 'Library' / 'LaunchAgents'


APP = Path.home() / 'Applications' / 'AVideo Consumer.app'
LAUNCHER = APP / 'Contents/MacOS/AVideoConsumer'


def install_launcher():
    if LAUNCHER.exists():
        subprocess.run(['codesign', '--verify', str(APP)], check=True)
        return
    LAUNCHER.parent.mkdir(parents=True, exist_ok=True)
    info = {
        'CFBundleIdentifier': 'local.avideo.consumer',
        'CFBundleExecutable': LAUNCHER.name,
        'CFBundleName': 'AVideo Consumer',
        'CFBundlePackageType': 'APPL',
        'CFBundleVersion': '1',
        'LSUIElement': True,
        'NSLocalNetworkUsageDescription': 'AVideo 使用局域网 Ollama 服务翻译影片标题和系列名。',
        'NSRemovableVolumesUsageDescription': 'AVideo 需要在媒体卷上更新影片文件名。',
    }
    (APP / 'Contents/Info.plist').write_bytes(plistlib.dumps(info))
    subprocess.run(['clang', str(ROOT / 'core/consumer_launcher.c'), '-o', str(LAUNCHER)], check=True)
    subprocess.run(['codesign', '--sign', '-', str(APP)], check=True)


def agent_path(name):
    return AGENTS / f'local.avideo.{name}.plist'


def definition(name):
    log = str(ROOT / 'data' / 'logs' / f'{name}.log')
    return {
        'Label': agent_path(name).stem,
        'ProgramArguments': [str(LAUNCHER)] if name == 'consumer' else [str(ROOT / '.venv/bin/python'), '-m', 'core.service_manager', name, '--supervisor'],
        'WorkingDirectory': str(ROOT),
        'EnvironmentVariables': {
            'AVIDEO_PROCESS_ROLE': name, 'AVIDEO_JAVDB_AUTOSTART': '0', 'PYTHONPATH': str(ROOT),
            'PATH': '/opt/homebrew/bin:/usr/local/bin:/usr/bin:/bin:/usr/sbin:/sbin',
        },
        'RunAtLoad': True,
        'KeepAlive': {'SuccessfulExit': False},
        'StandardOutPath': log,
        'StandardErrorPath': log,
    }


def start(name):
    path = agent_path(name)
    domain = f'gui/{os.getuid()}'
    target = f'{domain}/{path.stem}'
    if plistlib.loads(path.read_bytes()) != definition(name):
        raise ValueError(f'LaunchAgent 配置不匹配，请检查 {path}')
    if subprocess.run(['launchctl', 'print', target], stdout=subprocess.DEVNULL,
                      stderr=subprocess.DEVNULL).returncode:
        args = ['bootstrap', domain, str(path)]
    else:
        args = ['kickstart', target]
    result = subprocess.run(['launchctl', *args], capture_output=True, text=True)
    if result.returncode:
        raise ValueError(f'启动 {target} 失败: {result.stderr.strip()}')


if __name__ == '__main__':
    if sys.platform != 'darwin':
        sys.exit('LaunchAgents require macOS')
    from core.worker_client import store
    AGENTS.mkdir(parents=True, exist_ok=True)
    for service in ('consumer', 'browser'):
        if store().service(service)['alive']:
            sys.exit(f'请先停止 {service} 并等待服务退出')
    install_launcher()
    for service in ('consumer', 'browser'):
        file = agent_path(service)
        if not file.exists():
            with file.open('xb') as stream:
                plistlib.dump(definition(service), stream)
        start(service)
        print(f'Installed {file}')
