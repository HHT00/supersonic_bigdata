import click
from rich.console import Console
from rich.table import Table

console = Console()

@click.command()
@click.option('--name', default='World', help='要问候的人')
def cli(name):
    """一个使用 Click 和 Rich 的示例工具。"""
    table = Table(title="问候信息")
    table.add_column("属性", style="cyan")
    table.add_column("值", style="magenta")
    table.add_row("名字", name)
    table.add_row("状态", "[green]成功[/green]")
    console.print(table)

if __name__ == '__main__':
    cli()