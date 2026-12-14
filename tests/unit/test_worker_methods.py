from counter.client import Worker


def test_read_input_file(text_path):
    assert set(Worker.read_input_file(input_file=text_path)) == {
        'lorem', 'dolor', 'elit',
        'nunc', 'augue', 'vitae',
        'tortor', 'et', 'aenean',
        'efficitur', 'enim', 'at',
        'blandit', 'ornare',
    }


def test_split_to_intermediate():
    result = Worker.split_to_intermediate(
        words=["apple", "banana", "cherry", "date"],
        no_of_reducers=2,
    )
    assert result == [
        ["apple", "cherry"],
        ["banana", "date"],
    ]


def test_split_single_bucket():
    result = Worker.split_to_intermediate(
        words=["apple", "banana", "cherry"],
        no_of_reducers=1,
    )
    assert result == [["apple", "banana", "cherry"]]
