from counter.client import Worker

def test_read_input_file(text_path):
    assert set(Worker.read_input_file(input_file=text_path)) == {
        'lorem', 'dolor', 'elit',
        'nunc', 'augue', 'vitae',
        'tortor', 'et', 'aenean',
        'efficitur', 'enim', 'at',
        'blandit', 'ornare', 'et',

    }

def test_split_to_intermediate(text_path):
    assert Worker.split_to_intermediate(
        words=["A", "B", "C", "D"],
        no_of_reducers=2)==[
        ['A', 'C'],
        ['B', 'D']
    ]