
###
def round_decimal(num_str):
    try:
        if "e" in num_str:
            num_str = round_decimal(format(num_str, '.10f'))

        integer_part, decimal_part = num_str.split('.')
        return len(decimal_part.rstrip('0'))
    except ValueError:
        return 0

