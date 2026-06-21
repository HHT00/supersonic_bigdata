import pathlib

root_dir = pathlib.Path(__file__).parent.parent.parent.absolute()
def get_dir_root():
    return root_dir
print(get_dir_root())