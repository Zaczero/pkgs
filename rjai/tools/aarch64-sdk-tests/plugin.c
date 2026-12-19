typedef struct {
    double x;
    double y;
    double z;
} Triple;

typedef long (*Callback)(long);

Triple transform(Triple value) {
    return (Triple){value.x + 1, value.y + 2, value.z + 3};
}

long invoke_callback(Callback callback, long value) {
    return callback(value) + 5;
}
