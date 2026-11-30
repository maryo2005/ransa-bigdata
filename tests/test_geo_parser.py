import sys
sys.path.insert(0, 'd:/BigData_Ransa/ransa-bigdata')
from src.interface.services.geo_parser import parse_geojson_to_paths, get_risk_color


def test_linestring_parsing():
    ls = '{"type": "LineString", "coordinates": [[-77.0, -12.0], [-76.0, -11.0]]}'
    p, proc, omit = parse_geojson_to_paths(ls, {'ID_TRAMO': 'TR-1', 'RISK_SCORE': 0.25})
    assert len(p) == 1, 'Error en LineString'
    assert p[0]['color'] == [72, 187, 120, 210], 'Color verde incorrecto'
    assert proc == 1 and omit == 0


def test_multilinestring_parsing():
    mls = '{"type": "MultiLineString", "coordinates": [[[-77.0, -12.0], [-76.0, -11.0]], [[-75.0, -10.0], [-74.0, -9.0], [-73.0, -8.0]]]}'
    p, proc, omit = parse_geojson_to_paths(mls, {'ID_TRAMO': 'TR-2', 'RISK_SCORE': 0.45})
    assert len(p) == 2, 'Error en MultiLineString paths independientes'
    assert p[0]['color'] == [246, 173, 85, 210], 'Color naranja incorrecto'
    assert p[0]['path'][0] == [-77.0, -12.0], 'Orden [lon, lat] incorrecto'
    assert proc == 1 and omit == 0


def test_geometrycollection_parsing():
    gc = '{"type": "GeometryCollection", "geometries": [{"type": "LineString", "coordinates": [[-77.0, -12.0], [-76.0, -11.0]]}, {"type": "MultiLineString", "coordinates": [[[-75.0, -10.0], [-74.0, -9.0]]]}]}'
    p, proc, omit = parse_geojson_to_paths(gc, {'ID_TRAMO': 'TR-3', 'RISK_SCORE': 0.75})
    assert len(p) == 2, 'Error en GeometryCollection'
    assert p[0]['color'] == [229, 62, 62, 230], 'Color rojo incorrecto'
    assert proc == 2 and omit == 0


def test_non_linear_omitted():
    pt = '{"type": "Point", "coordinates": [-77.0, -12.0]}'
    p, proc, omit = parse_geojson_to_paths(pt, {'ID_TRAMO': 'TR-4', 'RISK_SCORE': 0.1})
    assert len(p) == 0 and omit == 1, 'Point debio ser omitido'


if __name__ == "__main__":
    test_linestring_parsing()
    test_multilinestring_parsing()
    test_geometrycollection_parsing()
    test_non_linear_omitted()
    print("ALL TESTS PASSED!")

