import glob, yaml

def test_workflows_yaml_validi():
    files = glob.glob('.github/workflows/*.y*ml')
    assert files
    for f in files:
        yaml.safe_load(open(f))

if __name__ == '__main__':
    test_workflows_yaml_validi()
    print('workflows YAML OK')
