def validate_dataframe(df):
    if df is None:
        raise ValueError("DataFrame cannot be None")

    return True